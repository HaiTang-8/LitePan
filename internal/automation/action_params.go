package automation

import (
	"strings"

	"litepan/internal/domain"
)

const (
	strmScrapeFailurePolicyAllFailed = "all_failed"
	strmScrapeFailurePolicyAnyFailed = "any_failed"
	strmScrapeFailurePolicyNever     = "never"
)

func parseDelaySeconds(params map[string]any) int {
	return clampInt(anyInt(params["seconds"]), 1, 24*3600)
}

type organizeActionParams struct {
	taskID         string
	maxRiskPercent int
}

func parseOrganizeActionParams(params map[string]any) organizeActionParams {
	maxRisk := 30
	if value := params["max_risk_percent"]; value != nil {
		maxRisk = clampInt(anyInt(value), 0, 100)
	}
	return organizeActionParams{
		taskID:         strings.TrimSpace(anyString(params["task_id"])),
		maxRiskPercent: maxRisk,
	}
}

type strmScanParams struct {
	taskID  int64
	runMode string
}

func parseStrmScanParams(params map[string]any) strmScanParams {
	mode := strings.TrimSpace(anyString(params["run_mode"]))
	if mode == "" {
		mode = domain.StrmRunModeAuto
	}
	return strmScanParams{taskID: int64(anyInt(params["task_id"])), runMode: mode}
}

type strmScrapeActionParams struct {
	taskID               int64
	writeMode            string
	failurePolicy        string
	invalidFailurePolicy bool
}

func parseStrmScrapeActionParams(params map[string]any) strmScrapeActionParams {
	policy := strings.TrimSpace(anyString(params["failure_policy"]))
	parsed := strmScrapeActionParams{
		taskID:        int64(anyInt(params["task_id"])),
		writeMode:     strings.TrimSpace(anyString(params["write_mode"])),
		failurePolicy: policy,
	}
	switch policy {
	case strmScrapeFailurePolicyAnyFailed, strmScrapeFailurePolicyNever:
	default:
		parsed.failurePolicy = strmScrapeFailurePolicyAllFailed
		parsed.invalidFailurePolicy = policy != "" && policy != strmScrapeFailurePolicyAllFailed
	}
	return parsed
}

type embyActionParams struct {
	configID  string
	mode      string
	libraryID string
}

func parseEmbyActionParams(params map[string]any) embyActionParams {
	mode := strings.TrimSpace(anyString(params["mode"]))
	if mode == "" {
		mode = "global"
	}
	return embyActionParams{
		configID:  strings.TrimSpace(anyString(params["emby_id"])),
		mode:      mode,
		libraryID: strings.TrimSpace(anyString(params["library_id"])),
	}
}

type embyRefreshActionParams struct {
	embyActionParams
	scanMode            string
	fallbackMode        string
	invalidScanMode     bool
	invalidFallbackMode bool
}

func parseEmbyRefreshActionParams(params map[string]any) embyRefreshActionParams {
	base := parseEmbyActionParams(params)
	scanMode := strings.TrimSpace(anyString(params["scan_mode"]))
	invalidScanMode := false
	switch scanMode {
	case "":
		scanMode = "full"
	case "full", "incremental":
	default:
		invalidScanMode = true
	}
	fallbackMode := strings.TrimSpace(anyString(params["fallback_mode"]))
	invalidFallbackMode := false
	switch fallbackMode {
	case "":
		fallbackMode = "scan"
	case "scan", "skip":
	default:
		invalidFallbackMode = true
	}
	return embyRefreshActionParams{
		embyActionParams:    base,
		scanMode:            scanMode,
		fallbackMode:        fallbackMode,
		invalidScanMode:     invalidScanMode,
		invalidFallbackMode: invalidFallbackMode,
	}
}

type guanyingRefreshActionParams struct {
	configID            string
	mode                string
	storageID           int64
	storageName         string
	scanMode            string
	fallbackMode        string
	invalidScanMode     bool
	invalidFallbackMode bool
}

func parseGuanyingRefreshActionParams(params map[string]any) guanyingRefreshActionParams {
	storageID := anyInt64(params["storage_id"])
	mode := strings.TrimSpace(anyString(params["mode"]))
	if mode == "" {
		mode = "storage"
	}
	scanMode := strings.TrimSpace(anyString(params["scan_mode"]))
	invalidScanMode := false
	switch scanMode {
	case "":
		scanMode = "incremental"
	case "incremental", "full":
	default:
		invalidScanMode = true
	}
	fallbackMode := strings.TrimSpace(anyString(params["fallback_mode"]))
	invalidFallbackMode := false
	switch fallbackMode {
	case "":
		fallbackMode = "skip"
	case "skip", "scan":
	default:
		invalidFallbackMode = true
	}
	return guanyingRefreshActionParams{
		configID:            strings.TrimSpace(anyString(params["guanying_id"])),
		mode:                mode,
		storageID:           storageID,
		storageName:         strings.TrimSpace(anyString(params["storage_name"])),
		scanMode:            scanMode,
		fallbackMode:        fallbackMode,
		invalidScanMode:     invalidScanMode,
		invalidFallbackMode: invalidFallbackMode,
	}
}

type fnosLibraryActionParams struct {
	libraryID   string
	libraryName string
	refreshMode int
}

func parseFnosLibraryActionParams(params map[string]any) fnosLibraryActionParams {
	return fnosLibraryActionParams{
		libraryID:   strings.TrimSpace(anyString(params["library_id"])),
		libraryName: strings.TrimSpace(anyString(params["library_name"])),
		refreshMode: anyInt(params["refresh_mode"]),
	}
}

// preparedAction 预解析刷新目录所依赖的任务参数。
type preparedAction struct {
	RuleAction
	organize organizeActionParams
	strm     strmScanParams
}

func prepareActions(actions []RuleAction) []preparedAction {
	prepared := make([]preparedAction, len(actions))
	for i, action := range actions {
		item := &prepared[i]
		item.RuleAction = action
		switch action.Type {
		case domain.AutomationActionOrganize:
			item.organize = parseOrganizeActionParams(action.Params)
		case domain.AutomationActionStrm:
			item.strm = parseStrmScanParams(action.Params)
		}
	}
	return prepared
}
