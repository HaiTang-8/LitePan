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
	"litepan/internal/share/dav"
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

type localFSStorageMatch struct {
	rootAbs     string
	mountPrefix string
	nameMatch   bool
}

type resolvedLocalFS struct {
	isDavRoot    bool
	isDavAccount bool
	useStatic    bool
	staticMatch  localFSStorageMatch
	davRootCands []localFSStorageMatch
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

	var resolvedFS resolvedLocalFS
	useLocalFSRoot := false
	if !hasManualRules && selected != nil {
		var err error
		resolvedFS, err = s.resolveLocalFSStorage(ctx, *selected, strmDirAbs)
		if err != nil {
			return RefreshResult{}, err
		}
		useLocalFSRoot = resolvedFS.useStatic
	}

	mapped := make([]mappedChange, 0, len(req.Changes))
	outsideCount := 0
	unmappedCount := 0
	sampleUnmapped := ""
	anyStrippedByMountPath := false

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
		case resolvedFS.isDavRoot:
			absChange := filepath.Join(strmDirAbs, filepath.FromSlash(relPath))
			cand, rel, isRoot, ok := selectBestDavRootCandidate(resolvedFS.davRootCands, absChange)
			if !ok {
				outsideCount++
				continue
			}
			var keep bool
			targetPath, mappedTaskRoot, keep = mapLocalFSMatchChange(cand, rel, isRoot, strmDirAbs, taskRelDir, ch.IsDir, updateType)
			if !keep {
				continue
			}
		case useLocalFSRoot:
			absChange := filepath.Join(strmDirAbs, filepath.FromSlash(relPath))
			rel, ok, isRoot := relUnderRoot(resolvedFS.staticMatch.rootAbs, absChange)
			if !ok {
				outsideCount++
				continue
			}
			var keep bool
			targetPath, mappedTaskRoot, keep = mapLocalFSMatchChange(resolvedFS.staticMatch, rel, isRoot, strmDirAbs, taskRelDir, ch.IsDir, updateType)
			if !keep {
				continue
			}
		case selected != nil:
			var isRoot, stripped bool
			targetPath, mappedTaskRoot, isRoot, stripped = mapChangeByMountPath(relPath, taskRelDir, selected.MountPath)
			if isRoot || targetPath == "" || targetPath == "/" {
				continue
			}
			if stripped {
				anyStrippedByMountPath = true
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
		if (useLocalFSRoot || resolvedFS.isDavRoot) && outsideCount > 0 && unmappedCount == 0 {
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

	var directStoragePaths *bool
	if storageID > 0 {
		direct := hasManualRules || resolvedFS.isDavRoot || resolvedFS.isDavAccount || useLocalFSRoot || anyStrippedByMountPath
		directStoragePaths = boolPtr(direct)
	}
	msg, err := s.postRefreshBatched(ctx, cfg, storageID, paths, directStoragePaths)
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

func (s *Service) resolveLocalFSStorage(ctx context.Context, target Storage, strmDirAbs string) (resolvedLocalFS, error) {
	isDavRoot, accountName, subPath, isDavAccount := inspectDavMountPath(target.MountPath)
	res := resolvedLocalFS{
		isDavRoot:    isDavRoot,
		isDavAccount: isDavAccount,
	}

	filterWebDAV := (isDavAccount || isDavRoot) && s.configs != nil
	var exposedRaw string
	var exposedOK bool
	if filterWebDAV {
		var err error
		exposedRaw, exposedOK, err = s.configs.Get(ctx, dav.ConfigWebDAVExposedAccounts)
		if err != nil {
			return res, err
		}
	}

	if s.listAccounts == nil {
		return res, nil
	}
	accounts, err := s.listAccounts(ctx)
	if err != nil {
		s.log.Warn("读取账号列表以匹配观影存储源失败", "error", err)
		return res, nil
	}
	localAccounts := make([]*domain.Account, 0, len(accounts))
	for _, acc := range accounts {
		if acc == nil || !acc.IsActive {
			continue
		}
		if !strings.EqualFold(strings.TrimSpace(acc.DriverType), "localfs") {
			continue
		}
		if filterWebDAV {
			exposed, err := dav.IsAccountExposedByRawConfig(exposedRaw, exposedOK, acc)
			if err != nil {
				return res, err
			}
			if !exposed {
				continue
			}
		}
		localAccounts = append(localAccounts, acc)
	}
	if len(localAccounts) == 0 {
		return res, nil
	}

	switch {
	case isDavAccount:
		for _, acc := range localAccounts {
			if strings.EqualFold(strings.TrimSpace(acc.Name), accountName) {
				rootAbs := decodeLocalFSRootPath(acc.Config)
				if subPath != "" {
					rootAbs = canonicalLocalDir(filepath.Join(rootAbs, filepath.FromSlash(subPath)))
				}
				res.useStatic = true
				res.staticMatch = localFSStorageMatch{rootAbs: rootAbs}
				return res, nil
			}
		}
		return res, nil
	case isDavRoot:
		targetName := strings.TrimSpace(target.Name)
		cands := make([]localFSStorageMatch, 0, len(localAccounts))
		for _, acc := range localAccounts {
			accName := strings.Trim(strings.TrimSpace(acc.Name), "/")
			if accName == "" {
				continue
			}
			cands = append(cands, localFSStorageMatch{
				rootAbs:     decodeLocalFSRootPath(acc.Config),
				mountPrefix: "/" + accName,
				nameMatch:   targetName != "" && strings.EqualFold(accName, targetName),
			})
		}
		res.davRootCands = cands
		return res, nil
	default:
		targetName := strings.TrimSpace(target.Name)
		if targetName != "" && strmDirAbs != "" {
			for _, acc := range localAccounts {
				if strings.EqualFold(strings.TrimSpace(acc.Name), targetName) {
					accRoot := decodeLocalFSRootPath(acc.Config)
					if _, ok, isRoot := relUnderRoot(strmDirAbs, accRoot); ok && !isRoot {
						res.useStatic = true
						res.staticMatch = localFSStorageMatch{rootAbs: accRoot}
						return res, nil
					}
				}
			}
		}
		return res, nil
	}
}

func selectBestDavRootCandidate(cands []localFSStorageMatch, absChange string) (best localFSStorageMatch, bestRel string, bestIsRoot bool, matched bool) {
	for _, cand := range cands {
		rel, ok, isRoot := relUnderRoot(cand.rootAbs, absChange)
		if !ok {
			continue
		}
		if !matched ||
			(cand.nameMatch && !best.nameMatch) ||
			(cand.nameMatch == best.nameMatch && len(cand.rootAbs) > len(best.rootAbs)) {
			best = cand
			bestRel = rel
			bestIsRoot = isRoot
			matched = true
		}
	}
	return best, bestRel, bestIsRoot, matched
}

func mapLocalFSMatchChange(match localFSStorageMatch, rel string, isRoot bool, strmDirAbs, taskRelDir string, isDir bool, updateType string) (targetPath, mappedTaskRoot string, keep bool) {
	if isRoot {
		if match.mountPrefix == "" || !isDir || updateType != "Deleted" {
			return "", "", false
		}
	}
	targetPath = joinUnixTarget(match.mountPrefix, rel)
	if match.mountPrefix != "" {
		mappedTaskRoot = normalizeUnixPath(match.mountPrefix)
	}
	if taskRelDir != "" {
		absTaskRoot := filepath.Join(strmDirAbs, filepath.FromSlash(taskRelDir))
		if taskRel, taskOK, taskIsRoot := relUnderRoot(match.rootAbs, absTaskRoot); taskOK {
			if taskIsRoot {
				if match.mountPrefix != "" {
					mappedTaskRoot = normalizeUnixPath(match.mountPrefix)
				} else {
					mappedTaskRoot = "/"
				}
			} else {
				mappedTaskRoot = joinUnixTarget(match.mountPrefix, taskRel)
			}
		}
	}
	return targetPath, mappedTaskRoot, true
}

func inspectDavMountPath(mountPath string) (isDavRoot bool, accountName string, subPath string, isDavAccount bool) {
	raw := strings.TrimSpace(strings.ReplaceAll(mountPath, "\\", "/"))
	if raw == "" {
		return false, "", "", false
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
				return true, "", "", false
			}
			return false, segs[i+1], strings.Join(segs[i+2:], "/"), true
		}
	}
	return false, "", "", false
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

func mapChangeByMountPath(relPath, taskRelDir, mountPath string) (string, string, bool, bool) {
	if taskRelDir != "" && (relPath == taskRelDir || strings.HasPrefix(relPath, taskRelDir+"/")) && strings.TrimSpace(mountPath) != "" {
		taskSegs := strings.Split(taskRelDir, "/")
		for n := len(taskSegs); n >= 1; n-- {
			prefix := strings.Join(taskSegs[:n], "/")
			if mountEndsWithSegments(mountPath, prefix) {
				rest := strings.TrimPrefix(strings.TrimPrefix(relPath, prefix), "/")
				taskRest := strings.TrimPrefix(strings.TrimPrefix(taskRelDir, prefix), "/")
				if rest == "" {
					return "/", "/", true, true
				}
				mappedTaskRoot := "/"
				if taskRest != "" {
					mappedTaskRoot = "/" + taskRest
				}
				return "/" + rest, mappedTaskRoot, false, true
			}
		}
	}
	mappedTaskRoot := ""
	if taskRelDir != "" {
		mappedTaskRoot = "/" + taskRelDir
	}
	return "/" + relPath, mappedTaskRoot, false, false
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
			taskRoot := normalizeUnixPath(rule.target)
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
