package embyproxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"litepan/internal/domain"
)

const (
	ScanModeFull        = "full"
	ScanModeIncremental = "incremental"

	FallbackModeScan = "scan"
	FallbackModeSkip = "skip"

	DefaultIncrementalMaxPaths = 200
	mediaUpdateBatchSize       = 100
)

type MediaPathChange struct {
	RelPath    string `json:"rel_path"`
	TaskRelDir string `json:"task_rel_dir,omitempty"`
	UpdateType string `json:"update_type"`
	IsDir      bool   `json:"is_dir,omitempty"`
}

type MediaUpdateItem struct {
	Path       string `json:"Path"`
	UpdateType string `json:"UpdateType"`
}

type mediaUpdatedPayload struct {
	Updates []MediaUpdateItem `json:"Updates"`
}

type strmPathRule struct {
	relPrefix string
	target    string
}

type mappedMediaChange struct {
	path           string
	updateType     string
	isDir          bool
	matchedLoc     string
	mappedTaskRoot string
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

func normalizeStrmPathMaps(raw string) string {
	entries := splitPathMapEntries(raw)
	out := make([]string, 0, len(entries))
	seen := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		var normalized string
		if left, right, ok := splitPathMapLine(entry); ok {
			left = strings.TrimRight(strings.ReplaceAll(strings.TrimSpace(left), "\\", "/"), "/")
			right = trimTrailingPathSep(strings.TrimSpace(right))
			if right == "" {
				continue
			}
			if left == "" {
				normalized = right
			} else {
				normalized = left + "=>" + right
			}
		} else {
			normalized = trimTrailingPathSep(entry)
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

func splitPathMapLine(line string) (string, string, bool) {
	for _, sep := range []string{"=>", "->"} {
		if idx := strings.Index(line, sep); idx >= 0 {
			return line[:idx], line[idx+len(sep):], true
		}
	}
	return "", "", false
}

func parseStrmPathMaps(raw, strmDir string) []strmPathRule {
	strmDirNorm := normalizeComparePath(strmDir)
	strmDirKey := canonicalPathKey(strmDir)
	entries := splitPathMapEntries(raw)
	rules := make([]strmPathRule, 0, len(entries))
	seen := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		relPrefix := ""
		target := ""
		if left, right, ok := splitPathMapLine(entry); ok {
			target = trimTrailingPathSep(strings.TrimSpace(right))
			leftNorm := normalizeComparePath(left)
			leftKey := canonicalPathKey(left)
			if strmDirKey != "" && (leftKey == strmDirKey || isStrictDescendantKey(leftKey, strmDirKey)) {
				relPrefix = strings.TrimPrefix(leftNorm[len(strmDirNorm):], "/")
			} else {
				relPrefix = normalizeRelSlash(left)
			}
		} else {
			target = trimTrailingPathSep(entry)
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

func extractLibraryLocations(item map[string]any) []string {
	var out []string
	seen := make(map[string]struct{})
	add := func(raw string) {
		p := trimTrailingPathSep(strings.TrimSpace(raw))
		if p == "" {
			return
		}
		key := canonicalPathKey(p)
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		out = append(out, p)
	}
	if locs, ok := item["Locations"].([]any); ok {
		for _, v := range locs {
			add(anyString(v))
		}
	}
	if subs, ok := item["SubFolders"].([]any); ok {
		for _, raw := range subs {
			sub, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			add(anyString(sub["Path"]))
		}
	}
	if opts, ok := item["LibraryOptions"].(map[string]any); ok {
		if infos, ok := opts["PathInfos"].([]any); ok {
			for _, raw := range infos {
				info, ok := raw.(map[string]any)
				if !ok {
					continue
				}
				add(anyString(info["Path"]))
			}
		}
	}
	return out
}

func (s *Service) refreshIncremental(ctx context.Context, cfg Config, mode string, req RefreshRequest) (RefreshResult, error) {
	libraryID := strings.TrimSpace(req.LibraryID)
	fallbackMode := strings.TrimSpace(req.FallbackMode)
	if fallbackMode == "" {
		fallbackMode = FallbackModeScan
	}
	if req.HasUpstream && len(req.Changes) == 0 {
		return RefreshResult{
			Mode:       "skipped",
			LibraryID:  libraryID,
			SkipReason: "本次上游任务无路径变动，已跳过通知 Emby/Jellyfin",
		}, nil
	}
	if !req.HasUpstream && len(req.Changes) == 0 {
		return s.fallbackIncremental(ctx, cfg, mode, libraryID, fallbackMode, "前面没有 STRM 或刮削步骤，无增量变动路径")
	}

	libraries, err := s.listLibraries(ctx, cfg)
	if err != nil {
		return RefreshResult{}, err
	}
	var selected *Library
	if mode == "library" {
		if libraryID == "" {
			return RefreshResult{}, domain.Errorf(domain.CodeValidation, "请选择 Emby/Jellyfin 媒体库")
		}
		for i := range libraries {
			if libraries[i].ID == libraryID {
				selected = &libraries[i]
				break
			}
		}
		if selected == nil {
			return RefreshResult{}, domain.Errorf(domain.CodeValidation, "所选 Emby/Jellyfin 媒体库不存在")
		}
	}

	allLocations := collectLibrariesLocations(libraries)
	allowedLocations := allLocations
	if selected != nil {
		allowedLocations = selected.Locations
		if len(allowedLocations) == 0 {
			return s.fallbackIncremental(ctx, cfg, mode, libraryID, fallbackMode, "未能获取所选 Emby/Jellyfin 媒体库的物理目录")
		}
	}

	rules := parseStrmPathMaps(cfg.StrmPathMaps, s.strmDir)
	hasManualRules := len(rules) > 0
	if !hasManualRules && len(allLocations) == 0 {
		return s.fallbackIncremental(ctx, cfg, mode, libraryID, fallbackMode, "未配置 Emby/JF STRM 目录，且未获取到媒体库路径")
	}

	mapped := make([]mappedMediaChange, 0, len(req.Changes))
	matchedOtherLibrary := false
	unmappedCount := 0
	sampleUnmapped := ""

	for _, ch := range req.Changes {
		relPath := normalizeRelSlash(ch.RelPath)
		if relPath == "" {
			continue
		}
		taskRelDir := normalizeRelSlash(ch.TaskRelDir)
		var embyPath, mappedTaskRoot string
		var ok bool
		if hasManualRules {
			embyPath, mappedTaskRoot, ok = mapWithRules(relPath, taskRelDir, rules, allowedLocations, allLocations)
		} else {
			embyPath, mappedTaskRoot, ok = inferEmbyPath(relPath, taskRelDir, s.strmDir, allLocations)
		}
		if !ok {
			unmappedCount++
			if sampleUnmapped == "" {
				sampleUnmapped = relPath
			}
			continue
		}
		matchedLoc := ""
		if len(allowedLocations) > 0 {
			loc, hit := longestMatchingLocation(embyPath, allowedLocations)
			if !hit {
				if selected != nil {
					if _, inOther := longestMatchingLocation(embyPath, allLocations); inOther {
						matchedOtherLibrary = true
						continue
					}
				}
				unmappedCount++
				if sampleUnmapped == "" {
					sampleUnmapped = embyPath
				}
				continue
			}
			matchedLoc = loc
		}
		mapped = append(mapped, mappedMediaChange{
			path:           embyPath,
			updateType:     normalizeUpdateType(ch.UpdateType),
			isDir:          ch.IsDir,
			matchedLoc:     matchedLoc,
			mappedTaskRoot: mappedTaskRoot,
		})
	}

	if len(mapped) == 0 {
		if selected != nil && matchedOtherLibrary && unmappedCount == 0 {
			return RefreshResult{
				Mode:        "skipped",
				LibraryID:   selected.ID,
				LibraryName: selected.Name,
				SkipReason:  "本次改动路径不涉及所选媒体库，已跳过通知",
			}, nil
		}
		reason := "未匹配到 Emby/Jellyfin 媒体库路径，请检查 Emby/JF STRM 目录配置"
		if sampleUnmapped != "" {
			reason = fmt.Sprintf("路径「%s」未匹配到 Emby/Jellyfin 媒体库目录，请检查 Emby/JF STRM 目录配置", sampleUnmapped)
		}
		return s.fallbackIncremental(ctx, cfg, mode, libraryID, fallbackMode, reason)
	}
	if unmappedCount > 0 && fallbackMode == FallbackModeScan {
		reason := fmt.Sprintf("有 %d 个改动路径未匹配到 Emby/Jellyfin 媒体库目录", unmappedCount)
		if sampleUnmapped != "" {
			reason = fmt.Sprintf("有 %d 个改动路径（如「%s」）未匹配到 Emby/Jellyfin 媒体库目录，请检查 Emby/JF STRM 目录配置", unmappedCount, sampleUnmapped)
		}
		return s.fallbackIncremental(ctx, cfg, mode, libraryID, fallbackMode, reason)
	}

	updates := consolidateMediaUpdates(mapped)
	if len(updates) == 0 {
		return RefreshResult{
			Mode:       "skipped",
			LibraryID:  libraryID,
			SkipReason: "归并后无有效变动路径，已跳过通知",
		}, nil
	}
	if len(updates) > DefaultIncrementalMaxPaths {
		reason := fmt.Sprintf("本次变动路径过多（%d 个，超过阈值 %d）", len(updates), DefaultIncrementalMaxPaths)
		return s.fallbackIncremental(ctx, cfg, mode, libraryID, fallbackMode, reason)
	}

	base := strings.TrimRight(cfg.EmbyURL, "/")
	if err := s.postMediaUpdatedBatched(ctx, base, cfg.APIKey, updates); err != nil {
		return RefreshResult{}, err
	}

	sampleLimit := min(5, len(updates))
	samples := make([]string, sampleLimit)
	for i := 0; i < sampleLimit; i++ {
		samples[i] = updates[i].Path
	}
	res := RefreshResult{
		Mode:        "path",
		PathsCount:  len(updates),
		SamplePaths: samples,
	}
	if selected != nil {
		res.LibraryID = selected.ID
		res.LibraryName = selected.Name
	}
	return res, nil
}

func (s *Service) fallbackIncremental(ctx context.Context, cfg Config, mode, libraryID, fallbackMode, reason string) (RefreshResult, error) {
	if fallbackMode == FallbackModeSkip {
		return RefreshResult{
			Mode:       "skipped",
			LibraryID:  libraryID,
			Fallback:   true,
			SkipReason: reason + "，已按设置跳过",
		}, nil
	}
	var res RefreshResult
	var err error
	if mode == "library" {
		res, err = s.refreshLibraryByID(ctx, cfg, libraryID)
	} else {
		res, err = s.refreshAllLibraries(ctx, strings.TrimRight(cfg.EmbyURL, "/"), cfg.APIKey)
	}
	if err != nil {
		return RefreshResult{}, err
	}
	res.Fallback = true
	res.FallbackReason = reason
	return res, nil
}

func (s *Service) postMediaUpdatedBatched(ctx context.Context, base, apiKey string, updates []MediaUpdateItem) error {
	useEmbyPrefix := false
	for start := 0; start < len(updates); start += mediaUpdateBatchSize {
		end := min(start+mediaUpdateBatchSize, len(updates))
		usedPrefix, err := s.postMediaUpdatedOnce(ctx, base, apiKey, updates[start:end], useEmbyPrefix)
		if err != nil {
			return err
		}
		useEmbyPrefix = usedPrefix
	}
	return nil
}

func (s *Service) postMediaUpdatedOnce(ctx context.Context, base, apiKey string, batch []MediaUpdateItem, forceEmbyPrefix bool) (bool, error) {
	body, err := json.Marshal(mediaUpdatedPayload{Updates: batch})
	if err != nil {
		return forceEmbyPrefix, domain.Wrap(domain.CodeInternal, err)
	}
	query := mediaServerQuery(apiKey).Encode()
	paths := []string{"/Library/Media/Updated"}
	if forceEmbyPrefix {
		paths = []string{"/emby/Library/Media/Updated"}
	} else if !strings.HasSuffix(strings.ToLower(base), "/emby") {
		paths = append(paths, "/emby/Library/Media/Updated")
	}
	for i, endpointPath := range paths {
		req, reqErr := http.NewRequestWithContext(ctx, http.MethodPost, base+endpointPath+"?"+query, bytes.NewReader(body))
		if reqErr != nil {
			return forceEmbyPrefix, domain.Wrap(domain.CodeInternal, reqErr)
		}
		req.Header.Set("Content-Type", "application/json")
		setMediaServerAuth(req, apiKey)
		resp, doErr := s.client.Do(req)
		if doErr != nil {
			return forceEmbyPrefix, embyTestConnectError(doErr)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusNotFound && i+1 < len(paths) {
			continue
		}
		if resp.StatusCode >= 300 && resp.StatusCode < 400 {
			return forceEmbyPrefix, domain.Errorf(domain.CodeDriverError, "Emby/Jellyfin 返回重定向 HTTP %d，请检查地址协议或反代配置", resp.StatusCode)
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 400 {
			return forceEmbyPrefix, embyTestHTTPError(resp.StatusCode)
		}
		return strings.HasPrefix(endpointPath, "/emby/"), nil
	}
	return forceEmbyPrefix, embyTestHTTPError(http.StatusNotFound)
}

func mapWithRules(relPath, taskRelDir string, rules []strmPathRule, allowedLocations, allLocations []string) (string, string, bool) {
	firstPath, firstTaskRoot, hasFirst := "", "", false
	otherPath, otherTaskRoot, hasOther := "", "", false
	for _, rule := range rules {
		var mapped, taskRoot string
		if rule.relPrefix == "" {
			mapped = joinTargetPath(rule.target, relPath)
			if taskRelDir != "" {
				taskRoot = joinTargetPath(rule.target, taskRelDir)
			}
		} else if relPath == rule.relPrefix || strings.HasPrefix(relPath, rule.relPrefix+"/") {
			suffix := strings.TrimPrefix(strings.TrimPrefix(relPath, rule.relPrefix), "/")
			mapped = joinTargetPath(rule.target, suffix)
			taskRoot = rule.target
			if taskRelDir != "" && strings.HasPrefix(taskRelDir, rule.relPrefix+"/") {
				taskRoot = joinTargetPath(rule.target, strings.TrimPrefix(taskRelDir, rule.relPrefix+"/"))
			}
		} else {
			continue
		}
		if len(allowedLocations) == 0 {
			return mapped, taskRoot, true
		}
		if _, hit := longestMatchingLocation(mapped, allowedLocations); hit {
			return mapped, taskRoot, true
		}
		if !hasOther && len(allLocations) > 0 {
			if _, hitOther := longestMatchingLocation(mapped, allLocations); hitOther {
				otherPath, otherTaskRoot, hasOther = mapped, taskRoot, true
			}
		}
		if !hasFirst {
			firstPath, firstTaskRoot, hasFirst = mapped, taskRoot, true
		}
	}
	if hasOther {
		return otherPath, otherTaskRoot, true
	}
	return firstPath, firstTaskRoot, hasFirst
}

func inferEmbyPath(relPath, taskRelDir, strmDir string, locations []string) (string, string, bool) {
	if strings.TrimSpace(strmDir) != "" {
		direct := joinTargetPath(trimTrailingPathSep(strmDir), relPath)
		if _, ok := longestMatchingLocation(direct, locations); ok {
			taskRoot := ""
			if taskRelDir != "" {
				taskRoot = joinTargetPath(trimTrailingPathSep(strmDir), taskRelDir)
			}
			return direct, taskRoot, true
		}
	}
	if taskRelDir == "" || (relPath != taskRelDir && !strings.HasPrefix(relPath, taskRelDir+"/")) {
		return "", "", false
	}
	taskSegs := strings.Split(taskRelDir, "/")
	for n := len(taskSegs); n >= 1; n-- {
		prefix := strings.Join(taskSegs[:n], "/")
		var matchedLocs []string
		for _, loc := range locations {
			if pathEndsWithSegments(loc, prefix) {
				matchedLocs = append(matchedLocs, loc)
			}
		}
		if len(matchedLocs) == 0 {
			continue
		}
		if len(matchedLocs) > 1 {
			return "", "", false
		}
		loc := matchedLocs[0]
		rest := strings.TrimPrefix(strings.TrimPrefix(relPath, prefix), "/")
		taskRest := strings.TrimPrefix(strings.TrimPrefix(taskRelDir, prefix), "/")
		return joinTargetPath(loc, rest), joinTargetPath(loc, taskRest), true
	}
	return "", "", false
}

func pathEndsWithSegments(loc, segs string) bool {
	locSlash := normalizeComparePath(loc)
	if isWindowsStylePath(loc) {
		locSlash = strings.ToLower(locSlash)
		segs = strings.ToLower(segs)
	}
	return locSlash == segs || strings.HasSuffix(locSlash, "/"+segs)
}

func consolidateMediaUpdates(mapped []mappedMediaChange) []MediaUpdateItem {
	type entry struct {
		path       string
		updateType string
		isDir      bool
	}
	byKey := make(map[string]entry, len(mapped))
	merge := func(targetPath, updateType string, isDir bool) {
		key := canonicalPathKey(targetPath)
		if key == "" {
			return
		}
		prev, exists := byKey[key]
		if !exists {
			byKey[key] = entry{path: targetPath, updateType: updateType, isDir: isDir}
			return
		}
		prev.isDir = prev.isDir || isDir
		prev.updateType = mergeUpdateType(prev.updateType, updateType)
		byKey[key] = prev
	}

	for _, item := range mapped {
		if item.updateType == "Deleted" {
			merge(item.path, "Deleted", item.isDir)
			continue
		}
		if item.isDir {
			if isProtectedRootDir(item.path, item.matchedLoc, item.mappedTaskRoot) {
				continue
			}
			merge(item.path, item.updateType, true)
			continue
		}
		parent := targetParentPath(item.path)
		if canCollapseToParent(parent, item.matchedLoc, item.mappedTaskRoot) {
			merge(parent, item.updateType, true)
		} else {
			merge(item.path, item.updateType, false)
		}
	}

	// 折叠已被祖先目录覆盖的严格子路径（非删除目录覆盖非删除子项，已删目录覆盖已删子项）
	activeDirKeys := make([]string, 0)
	deletedDirKeys := make([]string, 0)
	for key, item := range byKey {
		if !item.isDir {
			continue
		}
		if item.updateType == "Deleted" {
			deletedDirKeys = append(deletedDirKeys, key)
		} else {
			activeDirKeys = append(activeDirKeys, key)
		}
	}
	for key, item := range byKey {
		parents := activeDirKeys
		if item.updateType == "Deleted" {
			parents = deletedDirKeys
		}
		for _, dirKey := range parents {
			if key != dirKey && isStrictDescendantKey(key, dirKey) {
				delete(byKey, key)
				break
			}
		}
	}

	out := make([]MediaUpdateItem, 0, len(byKey))
	for _, item := range byKey {
		out = append(out, MediaUpdateItem{Path: item.path, UpdateType: item.updateType})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Path < out[j].Path
	})
	return out
}

func isProtectedRootDir(targetPath, matchedLoc, mappedTaskRoot string) bool {
	key := canonicalPathKey(targetPath)
	if key == "" {
		return true
	}
	if locKey := canonicalPathKey(matchedLoc); locKey != "" && key == locKey {
		return true
	}
	if taskKey := canonicalPathKey(mappedTaskRoot); taskKey != "" && key == taskKey {
		return true
	}
	return false
}

func canCollapseToParent(parent, matchedLoc, mappedTaskRoot string) bool {
	parentKey := canonicalPathKey(parent)
	if parentKey == "" {
		return false
	}
	if locKey := canonicalPathKey(matchedLoc); locKey != "" {
		if !isStrictDescendantKey(parentKey, locKey) {
			return false
		}
	}
	if taskKey := canonicalPathKey(mappedTaskRoot); taskKey != "" {
		if !isStrictDescendantKey(parentKey, taskKey) {
			return false
		}
	}
	return matchedLoc != "" || mappedTaskRoot != ""
}

func mergeUpdateType(a, b string) string {
	if a == b {
		return a
	}
	if a == "Deleted" || b == "Deleted" {
		return "Modified"
	}
	if a == "Created" || b == "Created" {
		return "Created"
	}
	return "Modified"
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

func collectLibrariesLocations(libraries []Library) []string {
	var out []string
	seen := make(map[string]struct{})
	for _, lib := range libraries {
		for _, loc := range lib.Locations {
			key := canonicalPathKey(loc)
			if key == "" {
				continue
			}
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			out = append(out, loc)
		}
	}
	return out
}

func longestMatchingLocation(targetPath string, locations []string) (string, bool) {
	targetKey := canonicalPathKey(targetPath)
	if targetKey == "" {
		return "", false
	}
	best := ""
	bestLen := -1
	for _, loc := range locations {
		locKey := canonicalPathKey(loc)
		if locKey == "" {
			continue
		}
		if targetKey == locKey || isStrictDescendantKey(targetKey, locKey) {
			if len(locKey) > bestLen {
				best = loc
				bestLen = len(locKey)
			}
		}
	}
	return best, bestLen >= 0
}

func isStrictDescendantKey(childKey, parentKey string) bool {
	if childKey == "" || parentKey == "" || childKey == parentKey {
		return false
	}
	if parentKey == "/" {
		return strings.HasPrefix(childKey, "/")
	}
	return strings.HasPrefix(childKey, parentKey+"/")
}

func joinTargetPath(base, relSlash string) string {
	base = trimTrailingPathSep(base)
	relSlash = normalizeRelSlash(relSlash)
	if relSlash == "" {
		return base
	}
	if usesBackslashSep(base) {
		winRel := strings.ReplaceAll(relSlash, "/", "\\")
		if strings.HasSuffix(base, "\\") {
			return base + winRel
		}
		return base + "\\" + winRel
	}
	if base == "" {
		return relSlash
	}
	if base == "/" || strings.HasSuffix(base, "/") {
		return base + relSlash
	}
	return base + "/" + relSlash
}

func targetParentPath(p string) string {
	p = trimTrailingPathSep(p)
	if p == "" {
		return ""
	}
	if isWindowsStylePath(p) {
		idx := strings.LastIndexAny(p, "/\\")
		if idx <= 0 {
			return ""
		}
		parent := p[:idx]
		if len(parent) == 2 && parent[1] == ':' {
			return parent + string(p[idx])
		}
		return parent
	}
	parent := path.Dir(p)
	if parent == "." || parent == p {
		return ""
	}
	return parent
}

func usesBackslashSep(p string) bool {
	if strings.Contains(p, "\\") {
		return true
	}
	return isWindowsStylePath(p) && !strings.Contains(p, "/")
}

func isWindowsStylePath(p string) bool {
	if strings.Contains(p, "\\") {
		return true
	}
	return len(p) >= 2 && p[1] == ':' && ((p[0] >= 'a' && p[0] <= 'z') || (p[0] >= 'A' && p[0] <= 'Z'))
}

func trimTrailingPathSep(p string) string {
	p = strings.TrimSpace(p)
	if p == "" || p == "/" || p == "\\" {
		return p
	}
	if len(p) == 3 && p[1] == ':' && (p[2] == '\\' || p[2] == '/') {
		return p
	}
	return strings.TrimRight(p, "/\\")
}

func normalizeRelSlash(raw string) string {
	s := strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	s = strings.TrimPrefix(s, "/")
	if s == "" {
		return ""
	}
	s = filepath.ToSlash(filepath.Clean(s))
	if s == "." || s == "/" || s == ".." || strings.HasPrefix(s, "../") {
		return ""
	}
	return s
}

func normalizeComparePath(raw string) string {
	s := strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	if s == "" {
		return ""
	}
	if s != "/" {
		s = strings.TrimRight(s, "/")
	}
	return s
}

func canonicalPathKey(raw string) string {
	s := normalizeComparePath(raw)
	if s == "" {
		return ""
	}
	if isWindowsStylePath(raw) {
		return strings.ToLower(s)
	}
	return s
}

func mergeLibraryLocations(base []Library, extra []map[string]any) {
	byID := make(map[string][]string, len(extra))
	byName := make(map[string][]string, len(extra))
	for _, item := range extra {
		locs := extractLibraryLocations(item)
		if len(locs) == 0 {
			continue
		}
		if id := strings.TrimSpace(stringValue(item, "ItemId", "Id")); id != "" {
			byID[id] = locs
		}
		if name := strings.ToLower(strings.TrimSpace(anyString(item["Name"]))); name != "" {
			byName[name] = locs
		}
	}
	for i := range base {
		if len(base[i].Locations) > 0 {
			continue
		}
		if locs := byID[base[i].ID]; len(locs) > 0 {
			base[i].Locations = slices.Clone(locs)
			continue
		}
		if locs := byName[strings.ToLower(base[i].Name)]; len(locs) > 0 {
			base[i].Locations = slices.Clone(locs)
		}
	}
}
