package strm

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"litepan/internal/domain"
)

type scanOwnership struct {
	accountID      int64
	parentID       string
	token          string
	secret         []byte
	isRetiredToken func(string) bool
}

func (o scanOwnership) owns(path string) bool {
	_, ref, ok := o.readReference(path)
	return ok && ref.Token == o.token
}

func (o scanOwnership) canReplace(ref PlayReference, item mediaCandidate) bool {
	if ref.Token == o.token {
		return true
	}
	if ref.Signature == "" && (o.isRetiredToken == nil || !o.isRetiredToken(ref.Token)) {
		return false
	}
	if ref.PathBased {
		dirs := slices.Clone(item.relDirs)
		return ref.RelativePath == strings.Join(append(dirs, item.fileName), "/")
	}
	return ref.FileID == item.fileID
}

func (o scanOwnership) readReference(path string) (string, PlayReference, bool) {
	const maxSize = 8192
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxSize {
		return "", PlayReference{}, false
	}
	f, err := os.Open(path)
	if err != nil {
		return "", PlayReference{}, false
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxSize+1))
	if err != nil || len(data) > maxSize {
		return "", PlayReference{}, false
	}
	value := strings.TrimSpace(string(data))
	if strings.ContainsAny(value, "\r\n") {
		return "", PlayReference{}, false
	}
	ref, ok := ParsePlayReference(value)
	if !ok || ref.AccountID != o.accountID || o.token == "" {
		return "", PlayReference{}, false
	}
	if ref.PathBased && ref.RootID != o.parentID {
		return "", PlayReference{}, false
	}
	if ref.Signature != "" {
		unsigned, ok := strings.CutSuffix(playURLPath(value), "/s/"+ref.Signature)
		if !ok || len(o.secret) == 0 || !VerifyPath(unsigned, ref.Signature, o.secret) {
			return "", PlayReference{}, false
		}
	}
	return value, ref, true
}

const (
	ScrapePendingMarkerName  = ".litepan-scrape-pending"
	ScrapeCompleteMarkerName = ".litepan-scrape-complete"
)

type scanCleanupPlan struct {
	root, folder string
	owns         func(string) bool
	stale        map[string]string // STRM 路径到允许清理的最上层扫描目录
	total        int
	staleDirs    int
}

func scanCleanup(ctx context.Context, root, folder string, scopes []cleanupScope, seen, skipped map[string]struct{}, remoteChildren map[string]map[string]struct{}, owns func(string) bool, failures *FailureCollector) (scanCleanupPlan, error) {
	folder = localTaskDir("", folder, nil)
	plan := scanCleanupPlan{root: root, folder: folder, owns: owns, stale: make(map[string]string)}
	missingDirs := make(map[string]bool)
	err := forEachMissingRemoteChildDir(root, folder, remoteChildren, func(path string) error {
		rel, err := filepath.Rel(root, path)
		if err == nil {
			missingDirs[rel] = false
		}
		return err
	})
	if err != nil {
		return plan, err
	}
	visited := make(map[string]struct{})
	affectedDirs := make(map[string]struct{})
	visitScope := func(scopeRel string, recursive bool) error {
		if addOversizedPathFailure(failures, ScanFailureStrm, scopeRel, true) {
			return nil
		}
		scopeRoot := filepath.Join(root, scopeRel)
		err := filepath.WalkDir(scopeRoot, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			if entry.IsDir() {
				if (path != scopeRoot && !recursive) || isStrmUnderSkipped(rel, folder, skipped) {
					return fs.SkipDir
				}
				if _, missing := missingDirs[rel]; recursive && missing {
					missingDirs[rel] = true
				}
				return nil
			}
			if !entry.Type().IsRegular() || !strings.EqualFold(filepath.Ext(entry.Name()), ".strm") {
				return nil
			}
			relSlash := filepath.ToSlash(rel)
			if _, ok := visited[rel]; ok {
				if base, stale := plan.stale[relSlash]; stale && len(scopeRel) < len(base) {
					plan.stale[relSlash] = scopeRel
				}
				return nil
			}
			visited[rel] = struct{}{}
			plan.total++
			if _, ok := seen[relSlash]; ok || !owns(path) {
				return nil
			}
			plan.stale[relSlash] = scopeRel
			for parent := filepath.Dir(rel); parent != folder && parent != "."; parent = filepath.Dir(parent) {
				if _, ok := missingDirs[parent]; ok {
					affectedDirs[parent] = struct{}{}
				}
			}
			return nil
		})
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, scope := range scopes {
		if err := visitScope(localTaskDir("", folder, scope.relDirs), scope.recursive); err != nil {
			return plan, err
		}
	}
	// 补查非递归入口漏掉的已删除目录。
	for dir, visited := range missingDirs {
		if visited {
			continue
		}
		if err := visitScope(dir, true); err != nil {
			return plan, err
		}
	}
	plan.staleDirs = len(affectedDirs)
	return plan, nil
}

const (
	strmDeleteThreshold    = 1000
	dirDeleteThreshold     = 20
	strmDeleteRatioMinimum = 20
)

func (p scanCleanupPlan) staleSTRM() func(string) bool {
	if len(p.stale) == 0 {
		return nil
	}
	return func(rel string) bool {
		_, ok := p.stale[filepath.ToSlash(rel)]
		return ok && p.owns(filepath.Join(p.root, rel))
	}
}

func (p scanCleanupPlan) protectReason() string {
	count := len(p.stale)
	if count >= strmDeleteThreshold || p.staleDirs >= dirDeleteThreshold || (count >= strmDeleteRatioMinimum && count >= p.total-count) {
		return fmt.Sprintf("本次拟清理 %d/%d 个本地 STRM，涉及 %d 个远端已删除目录，已触发保护。请核对网盘内容后手动执行同步", count, p.total, p.staleDirs)
	}
	return ""
}

func (p scanCleanupPlan) apply(ctx context.Context, record scanChangeRecorder) (int64, error) {
	removed, _, err := p.applyWithChanges(ctx, record)
	return removed, err
}

func (p scanCleanupPlan) applyWithChanges(ctx context.Context, record scanChangeRecorder) (int64, []PathChange, error) {
	if len(p.stale) == 0 {
		return 0, nil, nil
	}
	root, err := os.OpenRoot(p.root)
	if err != nil {
		return 0, nil, err
	}
	defer root.Close()
	folderSlash := normalizeChangeRelPath(p.folder)
	var removed int64
	removedFiles := make(map[string]struct{})
	removedDirs := make(map[string]struct{})
	for rel, scope := range p.stale {
		if err := ctx.Err(); err != nil {
			return removed, finalizeCleanupChanges(folderSlash, removedFiles, removedDirs), err
		}
		path := filepath.Join(p.root, filepath.FromSlash(rel))
		if !p.owns(path) {
			continue
		}
		rel = filepath.FromSlash(rel)
		deleted, err := removeStaleStrmAndSameStemSidecars(root, rel, record)
		if deleted {
			removed++
			if fileSlash := normalizeChangeRelPath(rel); fileSlash != "" {
				removedFiles[fileSlash] = struct{}{}
			}
		}
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return removed, finalizeCleanupChanges(folderSlash, removedFiles, removedDirs), err
		}
		parent := filepath.Dir(rel)
		for dir := parent; dir != "."; dir = filepath.Dir(dir) {
			if dir == p.folder && dir != parent {
				break
			}
			cleared, err := clearUnusedMediaDirectory(root, dir, record)
			if err != nil {
				return removed, finalizeCleanupChanges(folderSlash, removedFiles, removedDirs), err
			}
			if !cleared || dir == p.folder {
				break
			}
			if err := root.Remove(dir); err == nil {
				record.add(domain.StrmRunRemoved, "directory", dir, "清理没有媒体的空目录")
			} else if !os.IsNotExist(err) {
				break
			}
			if dirSlash := normalizeChangeRelPath(dir); dirSlash != "" {
				removedDirs[dirSlash] = struct{}{}
			}
			if dir == scope {
				break
			}
		}
	}
	return removed, finalizeCleanupChanges(folderSlash, removedFiles, removedDirs), nil
}

func finalizeCleanupChanges(folderSlash string, removedFiles, removedDirs map[string]struct{}) []PathChange {
	if len(removedFiles) == 0 && len(removedDirs) == 0 {
		return nil
	}
	hasRemovedAncestor := func(p string) bool {
		for cur := normalizeChangeRelPath(filepath.Dir(filepath.FromSlash(p))); cur != "" && cur != p; {
			if _, ok := removedDirs[cur]; ok {
				return true
			}
			next := normalizeChangeRelPath(filepath.Dir(filepath.FromSlash(cur)))
			if next == cur {
				break
			}
			cur = next
		}
		return false
	}

	var changes []PathChange
	survivingParents := make(map[string]struct{})
	for dir := range removedDirs {
		if hasRemovedAncestor(dir) {
			continue
		}
		changes = appendPathChange(changes, dir, folderSlash, PathChangeDeleted, true)
		parent := normalizeChangeRelPath(filepath.Dir(filepath.FromSlash(dir)))
		if parent != "" && parent != folderSlash && strings.HasPrefix(parent, folderSlash+"/") {
			if _, alsoRemoved := removedDirs[parent]; !alsoRemoved && !hasRemovedAncestor(parent) {
				survivingParents[parent] = struct{}{}
			}
		}
	}
	for parent := range survivingParents {
		changes = appendPathChange(changes, parent, folderSlash, PathChangeModified, true)
	}
	for file := range removedFiles {
		if hasRemovedAncestor(file) {
			continue
		}
		changes = appendPathChange(changes, file, folderSlash, PathChangeDeleted, false)
	}
	return changes
}

// 目录只剩共用附件或刮削标记时可清理。
func clearUnusedMediaDirectory(root *os.Root, dir string, record scanChangeRecorder) (bool, error) {
	entries, err := fs.ReadDir(root.FS(), filepath.ToSlash(dir))
	if os.IsNotExist(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		name := entry.Name()
		if !entry.Type().IsRegular() || (!isSharedMediaSidecar(name) && name != ScrapePendingMarkerName && name != ScrapeCompleteMarkerName) {
			return false, nil
		}
	}
	for _, entry := range entries {
		path := filepath.Join(dir, entry.Name())
		if err := root.Remove(path); err == nil {
			record.add(domain.StrmRunRemoved, "metadata", path, "目录已无媒体，清理共用元数据")
		} else if !os.IsNotExist(err) {
			return false, err
		}
	}
	return true, nil
}
