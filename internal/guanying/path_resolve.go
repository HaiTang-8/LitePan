package guanying

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"path"
	"path/filepath"
	"sort"
	"strings"

	"litepan/internal/domain"
)

type strmPathRule struct {
	relPrefix string
	target    string
}

type mappedChange struct {
	path           string
	updateType     string
	isDir          bool
	mappedTaskRoot string
}

func (s *Service) refreshIncremental(ctx context.Context, cfg storedConfig, mode string, req RefreshRequest) (RefreshResult, error) {
	storageID := int64(0)
	storageName := strings.TrimSpace(req.StorageName)
	if mode == ModeStorage {
		storageID = req.StorageID
	} else {
		storageName = ""
	}

	fallbackMode := strings.TrimSpace(req.FallbackMode)
	if fallbackMode == "" {
		fallbackMode = FallbackModeSkip
	}
	if fallbackMode != FallbackModeSkip && fallbackMode != FallbackModeScan {
		return RefreshResult{}, domain.Errorf(domain.CodeValidation, "观影增量降级策略无效")
	}

	if req.HasUpstream && len(req.Changes) == 0 {
		return RefreshResult{
			Mode:        "skipped",
			StorageID:   storageID,
			StorageName: storageName,
			SkipReason:  "本次上游任务无路径变动，已跳过通知观影",
		}, nil
	}
	if !req.HasUpstream && len(req.Changes) == 0 {
		return s.fallbackIncremental(ctx, cfg, mode, storageID, storageName, true, fallbackMode, "前面没有 STRM 或刮削步骤，无增量变动路径")
	}

	var selected *Storage
	if mode == ModeStorage {
		var err error
		selected, err = s.findStorageByID(ctx, cfg, storageID)
		if err != nil {
			return RefreshResult{}, err
		}
		storageName = selected.Name
	}

	strmDirAbs := canonicalLocalDir(s.strmDir)
	rules := parseStrmPathMaps(cfg.StrmPathMaps, strmDirAbs, s.strmDir)
	hasManualRules := len(rules) > 0

	storageRootAbs := ""
	useLocalFSRoot := false
	if !hasManualRules && selected != nil {
		if root, ok := s.resolveLocalFSStorageRoot(ctx, *selected); ok {
			storageRootAbs = root
			useLocalFSRoot = true
		}
	}

	mapped := make([]mappedChange, 0, len(req.Changes))
	outsideCount := 0
	unmappedCount := 0
	sampleUnmapped := ""

	for _, ch := range req.Changes {
		relPath := normalizeRelSlash(ch.RelPath)
		if relPath == "" {
			continue
		}
		taskRelDir := normalizeRelSlash(ch.TaskRelDir)
		updateType := normalizeUpdateType(ch.UpdateType)

		var targetPath, mappedTaskRoot string
		switch {
		case hasManualRules:
			var ok bool
			targetPath, mappedTaskRoot, ok = mapChangeWithRules(relPath, taskRelDir, rules)
			if !ok {
				unmappedCount++
				if sampleUnmapped == "" {
					sampleUnmapped = relPath
				}
				continue
			}
			if targetPath == "/" {
				continue
			}
		case useLocalFSRoot:
			absChange := filepath.Join(strmDirAbs, filepath.FromSlash(relPath))
			rel, ok, isRoot := relUnderRoot(storageRootAbs, absChange)
			if !ok {
				outsideCount++
				continue
			}
			if isRoot {
				continue
			}
			targetPath = "/" + rel
			if taskRelDir != "" {
				absTaskRoot := filepath.Join(strmDirAbs, filepath.FromSlash(taskRelDir))
				if taskRel, taskOK, taskIsRoot := relUnderRoot(storageRootAbs, absTaskRoot); taskOK {
					if taskIsRoot {
						mappedTaskRoot = "/"
					} else {
						mappedTaskRoot = "/" + taskRel
					}
				}
			}
		case selected != nil:
			var isRoot bool
			targetPath, mappedTaskRoot, isRoot = mapChangeByMountPath(relPath, taskRelDir, selected.MountPath)
			if isRoot || targetPath == "" || targetPath == "/" {
				continue
			}
		default:
			targetPath = "/" + relPath
			if taskRelDir != "" {
				mappedTaskRoot = "/" + taskRelDir
			}
		}

		mapped = append(mapped, mappedChange{
			path:           targetPath,
			updateType:     updateType,
			isDir:          ch.IsDir,
			mappedTaskRoot: mappedTaskRoot,
		})
	}

	if len(mapped) == 0 {
		if useLocalFSRoot && outsideCount > 0 && unmappedCount == 0 {
			return RefreshResult{
				Mode:        "skipped",
				StorageID:   storageID,
				StorageName: storageName,
				SkipReason:  "本次改动路径不涉及所选观影存储源，已跳过通知",
			}, nil
		}
		if unmappedCount > 0 {
			reason := "未匹配到观影路径前缀规则，请检查路径前缀覆盖配置"
			if sampleUnmapped != "" {
				reason = fmt.Sprintf("路径「%s」未匹配到观影路径前缀规则，请检查路径前缀覆盖配置", sampleUnmapped)
			}
			return s.fallbackIncremental(ctx, cfg, mode, storageID, storageName, false, fallbackMode, reason)
		}
		return RefreshResult{
			Mode:        "skipped",
			StorageID:   storageID,
			StorageName: storageName,
			SkipReason:  "归并后无有效变动路径，已跳过通知",
		}, nil
	}

	if unmappedCount > 0 && fallbackMode == FallbackModeScan {
		reason := fmt.Sprintf("有 %d 个改动路径未匹配到观影路径前缀规则", unmappedCount)
		if sampleUnmapped != "" {
			reason = fmt.Sprintf("有 %d 个改动路径（如「%s」）未匹配到观影路径前缀规则", unmappedCount, sampleUnmapped)
		}
		return s.fallbackIncremental(ctx, cfg, mode, storageID, storageName, false, fallbackMode, reason)
	}

	paths := consolidatePaths(mapped)
	if len(paths) == 0 {
		return RefreshResult{
			Mode:        "skipped",
			StorageID:   storageID,
			StorageName: storageName,
			SkipReason:  "归并后无有效变动路径，已跳过通知",
		}, nil
	}
	if len(paths) > DefaultIncrementalMaxPaths {
		reason := fmt.Sprintf("本次变动路径过多（%d 个，超过阈值 %d）", len(paths), DefaultIncrementalMaxPaths)
		return s.fallbackIncremental(ctx, cfg, mode, storageID, storageName, false, fallbackMode, reason)
	}

	msg, err := s.postRefreshBatched(ctx, cfg, storageID, paths)
	if err != nil {
		return RefreshResult{}, err
	}

	sampleLimit := min(5, len(paths))
	return RefreshResult{
		Mode:        "path",
		StorageID:   storageID,
		StorageName: storageName,
		PathsCount:  len(paths),
		SamplePaths: append([]string(nil), paths[:sampleLimit]...),
		Message:     msg,
	}, nil
}

func (s *Service) fallbackIncremental(ctx context.Context, cfg storedConfig, mode string, storageID int64, storageName string, verifyStorage bool, fallbackMode, reason string) (RefreshResult, error) {
	if fallbackMode == FallbackModeSkip {
		return RefreshResult{
			Mode:        "skipped",
			StorageID:   storageID,
			StorageName: storageName,
			Fallback:    true,
			SkipReason:  reason + "，已按设置跳过",
		}, nil
	}
	res, err := s.refreshFull(ctx, cfg, mode, storageID, storageName, verifyStorage)
	if err != nil {
		return RefreshResult{}, err
	}
	res.Fallback = true
	res.FallbackReason = reason
	return res, nil
}

func (s *Service) resolveLocalFSStorageRoot(ctx context.Context, target Storage) (string, bool) {
	if s.listAccounts == nil {
		return "", false
	}
	accounts, err := s.listAccounts(ctx)
	if err != nil {
		s.log.Warn("读取账号列表以匹配观影存储源失败", "error", err)
		return "", false
	}
	localAccounts := make([]*domain.Account, 0, len(accounts))
	for _, acc := range accounts {
		if acc == nil || !acc.IsActive {
			continue
		}
		if !strings.EqualFold(strings.TrimSpace(acc.DriverType), "localfs") {
			continue
		}
		localAccounts = append(localAccounts, acc)
	}
	if len(localAccounts) == 0 {
		return "", false
	}

	// Priority 2: parse /dav/<accountName>[/<subPath>] from target.MountPath.
	if accountName, subPath, ok := parseDavMountPath(target.MountPath); ok {
		for _, acc := range localAccounts {
			if strings.EqualFold(strings.TrimSpace(acc.Name), accountName) {
				rootAbs := decodeLocalFSRootPath(acc.Config)
				if subPath != "" {
					rootAbs = canonicalLocalDir(filepath.Join(rootAbs, filepath.FromSlash(subPath)))
				}
				return rootAbs, true
			}
		}
	}

	// Priority 3: match active localfs account by storage name (case-insensitive).
	targetName := strings.TrimSpace(target.Name)
	if targetName != "" {
		for _, acc := range localAccounts {
			if strings.EqualFold(strings.TrimSpace(acc.Name), targetName) {
				return decodeLocalFSRootPath(acc.Config), true
			}
		}
	}
	return "", false
}

func parseDavMountPath(mountPath string) (string, string, bool) {
	raw := strings.TrimSpace(strings.ReplaceAll(mountPath, "\\", "/"))
	if raw == "" {
		return "", "", false
	}
	if unescaped, err := url.PathUnescape(raw); err == nil {
		raw = unescaped
	}
	parts := strings.Split(raw, "/")
	segs := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" && p != "." {
			segs = append(segs, p)
		}
	}
	for i, seg := range segs {
		if strings.EqualFold(seg, "dav") {
			if i+1 >= len(segs) {
				return "", "", false
			}
			accountName := segs[i+1]
			subPath := strings.Join(segs[i+2:], "/")
			return accountName, subPath, true
		}
	}
	return "", "", false
}

func decodeLocalFSRootPath(rawConfig string) string {
	rootPath := ""
	if strings.TrimSpace(rawConfig) != "" {
		var cfg map[string]any
		if json.Unmarshal([]byte(rawConfig), &cfg) == nil {
			if v, ok := cfg["root_path"].(string); ok {
				rootPath = strings.TrimSpace(v)
			}
		}
	}
	if rootPath == "" {
		rootPath = "/"
	}
	return canonicalLocalDir(rootPath)
}

func canonicalLocalDir(raw string) string {
	p := strings.TrimSpace(raw)
	if p == "" {
		return ""
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		abs = filepath.Clean(p)
	}
	return evalExistingSymlinks(abs)
}

func evalExistingSymlinks(abs string) string {
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return resolved
	}
	var tail []string
	cur := abs
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return abs
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return resolved
		}
	}
}

func relUnderRoot(rootAbs, targetAbs string) (string, bool, bool) {
	rel, err := filepath.Rel(rootAbs, targetAbs)
	if err != nil {
		return "", false, false
	}
	relSlash := filepath.ToSlash(rel)
	if relSlash == "." {
		return "", true, true
	}
	if relSlash == ".." || strings.HasPrefix(relSlash, "../") || filepath.IsAbs(rel) {
		return "", false, false
	}
	return strings.TrimPrefix(relSlash, "/"), true, false
}

func mapChangeByMountPath(relPath, taskRelDir, mountPath string) (string, string, bool) {
	if taskRelDir != "" && (relPath == taskRelDir || strings.HasPrefix(relPath, taskRelDir+"/")) && strings.TrimSpace(mountPath) != "" {
		taskSegs := strings.Split(taskRelDir, "/")
		for n := len(taskSegs); n >= 1; n-- {
			prefix := strings.Join(taskSegs[:n], "/")
			if mountEndsWithSegments(mountPath, prefix) {
				rest := strings.TrimPrefix(strings.TrimPrefix(relPath, prefix), "/")
				taskRest := strings.TrimPrefix(strings.TrimPrefix(taskRelDir, prefix), "/")
				if rest == "" {
					return "/", "/", true
				}
				mappedTaskRoot := "/"
				if taskRest != "" {
					mappedTaskRoot = "/" + taskRest
				}
				return "/" + rest, mappedTaskRoot, false
			}
		}
	}
	mappedTaskRoot := ""
	if taskRelDir != "" {
		mappedTaskRoot = "/" + taskRelDir
	}
	return "/" + relPath, mappedTaskRoot, false
}

func mountEndsWithSegments(mountPath, segs string) bool {
	if unescaped, err := url.PathUnescape(mountPath); err == nil {
		mountPath = unescaped
	}
	norm := normalizeUnixPath(mountPath)
	if norm == "" || norm == "/" {
		return false
	}
	trimmed := strings.TrimPrefix(norm, "/")
	return trimmed == segs || strings.HasSuffix(trimmed, "/"+segs)
}

func mapChangeWithRules(relPath, taskRelDir string, rules []strmPathRule) (string, string, bool) {
	for _, rule := range rules {
		if rule.relPrefix == "" {
			mapped := joinUnixTarget(rule.target, relPath)
			taskRoot := ""
			if taskRelDir != "" {
				taskRoot = joinUnixTarget(rule.target, taskRelDir)
			}
			return mapped, taskRoot, true
		}
		if relPath == rule.relPrefix || strings.HasPrefix(relPath, rule.relPrefix+"/") {
			suffix := strings.TrimPrefix(strings.TrimPrefix(relPath, rule.relPrefix), "/")
			mapped := joinUnixTarget(rule.target, suffix)
			taskRoot := normalizeUnixPath(rule.target)
			if taskRelDir != "" && strings.HasPrefix(taskRelDir, rule.relPrefix+"/") {
				taskRoot = joinUnixTarget(rule.target, strings.TrimPrefix(taskRelDir, rule.relPrefix+"/"))
			}
			return mapped, taskRoot, true
		}
	}
	return "", "", false
}

func consolidatePaths(mapped []mappedChange) []string {
	type entry struct {
		path  string
		isDir bool
	}
	byKey := make(map[string]entry, len(mapped))
	merge := func(targetPath string, isDir bool) {
		p := normalizeUnixPath(targetPath)
		if p == "" || p == "/" {
			return
		}
		prev, exists := byKey[p]
		if !exists {
			byKey[p] = entry{path: p, isDir: isDir}
			return
		}
		prev.isDir = prev.isDir || isDir
		byKey[p] = prev
	}

	for _, item := range mapped {
		p := normalizeUnixPath(item.path)
		if p == "" || p == "/" {
			continue
		}
		taskRoot := normalizeUnixPath(item.mappedTaskRoot)
		if item.isDir {
			if item.updateType != "Deleted" && taskRoot != "" && taskRoot != "/" && p == taskRoot {
				continue
			}
			merge(p, true)
			continue
		}
		parent := path.Dir(p)
		if canCollapseToParent(parent, taskRoot) {
			merge(parent, true)
		} else {
			merge(p, false)
		}
	}

	dirKeys := make([]string, 0)
	for key, item := range byKey {
		if item.isDir {
			dirKeys = append(dirKeys, key)
		}
	}
	for key := range byKey {
		for _, dirKey := range dirKeys {
			if key != dirKey && isStrictDescendant(key, dirKey) {
				delete(byKey, key)
				break
			}
		}
	}

	out := make([]string, 0, len(byKey))
	for _, item := range byKey {
		out = append(out, item.path)
	}
	sort.Strings(out)
	return out
}

func canCollapseToParent(parent, mappedTaskRoot string) bool {
	if parent == "" || parent == "." || parent == "/" {
		return false
	}
	if mappedTaskRoot != "" && mappedTaskRoot != "/" {
		return isStrictDescendant(parent, mappedTaskRoot)
	}
	return true
}

func isStrictDescendant(child, parent string) bool {
	if child == "" || parent == "" || child == parent {
		return false
	}
	if parent == "/" {
		return strings.HasPrefix(child, "/")
	}
	return strings.HasPrefix(child, parent+"/")
}

func normalizeUpdateType(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "created":
		return "Created"
	case "deleted":
		return "Deleted"
	default:
		return "Modified"
	}
}

func splitPathMapEntries(raw string) []string {
	replaced := strings.NewReplacer("\r\n", "\n", "；", ";").Replace(raw)
	var out []string
	for _, line := range strings.Split(replaced, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		for _, part := range strings.Split(line, ";") {
			if part = strings.TrimSpace(part); part != "" {
				out = append(out, part)
			}
		}
	}
	return out
}

func splitPathMapLine(line string) (string, string, bool) {
	for _, sep := range []string{"=>", "->"} {
		if idx := strings.Index(line, sep); idx >= 0 {
			return line[:idx], line[idx+len(sep):], true
		}
	}
	return "", "", false
}

func normalizeStrmPathMaps(raw string) string {
	entries := splitPathMapEntries(raw)
	out := make([]string, 0, len(entries))
	seen := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		var normalized string
		if left, right, ok := splitPathMapLine(entry); ok {
			left = strings.TrimRight(strings.ReplaceAll(strings.TrimSpace(left), "\\", "/"), "/")
			right = trimTrailingSlash(strings.TrimSpace(right))
			if right == "" {
				continue
			}
			if left == "" {
				normalized = right
			} else {
				normalized = left + "=>" + right
			}
		} else {
			normalized = trimTrailingSlash(entry)
		}
		if normalized == "" {
			continue
		}
		if _, exists := seen[normalized]; exists {
			continue
		}
		seen[normalized] = struct{}{}
		out = append(out, normalized)
	}
	return strings.Join(out, ";")
}

func parseStrmPathMaps(raw string, strmDirs ...string) []strmPathRule {
	normStrmDirs := make([]string, 0, len(strmDirs))
	for _, dir := range strmDirs {
		if n := trimTrailingSlash(strings.ReplaceAll(strings.TrimSpace(dir), "\\", "/")); n != "" {
			normStrmDirs = append(normStrmDirs, n)
		}
	}
	entries := splitPathMapEntries(raw)
	rules := make([]strmPathRule, 0, len(entries))
	seen := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		relPrefix := ""
		target := ""
		if left, right, ok := splitPathMapLine(entry); ok {
			target = normalizeUnixPath(right)
			leftNorm := trimTrailingSlash(strings.ReplaceAll(strings.TrimSpace(left), "\\", "/"))
			matchedDir := false
			for _, strmDirNorm := range normStrmDirs {
				if leftNorm == strmDirNorm || isStrictDescendant(leftNorm, strmDirNorm) {
					relPrefix = strings.TrimPrefix(leftNorm[len(strmDirNorm):], "/")
					matchedDir = true
					break
				}
			}
			if !matchedDir {
				relPrefix = normalizeRelSlash(left)
			}
		} else {
			target = normalizeUnixPath(entry)
		}
		if target == "" {
			continue
		}
		key := relPrefix + "\x00" + target
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		rules = append(rules, strmPathRule{relPrefix: relPrefix, target: target})
	}
	sort.SliceStable(rules, func(i, j int) bool {
		if len(rules[i].relPrefix) != len(rules[j].relPrefix) {
			return len(rules[i].relPrefix) > len(rules[j].relPrefix)
		}
		return rules[i].relPrefix < rules[j].relPrefix
	})
	return rules
}

func joinUnixTarget(base, relSlash string) string {
	base = normalizeUnixPath(base)
	relSlash = normalizeRelSlash(relSlash)
	if relSlash == "" {
		if base == "" {
			return "/"
		}
		return base
	}
	if base == "" || base == "/" {
		return "/" + relSlash
	}
	return base + "/" + relSlash
}

func normalizeUnixPath(raw string) string {
	s := strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	if s == "" {
		return ""
	}
	if !strings.HasPrefix(s, "/") {
		s = "/" + s
	}
	cleaned := path.Clean(s)
	if cleaned == "." {
		return ""
	}
	return cleaned
}

func trimTrailingSlash(p string) string {
	p = strings.TrimSpace(p)
	if p == "" || p == "/" {
		return p
	}
	return strings.TrimRight(p, "/\\")
}

func normalizeRelSlash(raw string) string {
	s := strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	s = strings.TrimLeft(s, "/")
	if s == "" {
		return ""
	}
	s = filepath.ToSlash(filepath.Clean(s))
	if s == "." || s == "/" || s == ".." || strings.HasPrefix(s, "../") {
		return ""
	}
	return s
}

func normalizeManualPaths(rawPaths []string) []string {
	out := make([]string, 0, len(rawPaths))
	seen := make(map[string]struct{}, len(rawPaths))
	for _, raw := range rawPaths {
		p := normalizeUnixPath(raw)
		if p == "" {
			continue
		}
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		out = append(out, p)
	}
	return out
}
