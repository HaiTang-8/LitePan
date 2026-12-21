package automation

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"litepan/internal/domain"
	"litepan/internal/embyproxy"
	"litepan/internal/guanying"
	"litepan/internal/strm"
	"litepan/internal/strmscrape"
)

type trackedMediaChange struct {
	seq    int
	change embyproxy.MediaPathChange
}

type runChangeTracker struct {
	seq              int
	upstreamCount    int
	changes          []trackedMediaChange
	consumedByTarget map[string]int
}

func newRunChangeTracker() *runChangeTracker {
	return &runChangeTracker{consumedByTarget: make(map[string]int)}
}

func (t *runChangeTracker) recordUpstream(changes []strm.PathChange) {
	if t == nil {
		return
	}
	t.upstreamCount++
	for _, ch := range changes {
		t.seq++
		t.changes = append(t.changes, trackedMediaChange{
			seq: t.seq,
			change: embyproxy.MediaPathChange{
				RelPath:    ch.RelPath,
				TaskRelDir: ch.TaskRelDir,
				UpdateType: ch.UpdateType,
				IsDir:      ch.IsDir,
			},
		})
	}
}

func (t *runChangeTracker) pendingFor(targetKey string) (bool, []embyproxy.MediaPathChange, int) {
	if t == nil {
		return false, nil, 0
	}
	lastSeq := t.consumedByTarget[targetKey]
	var out []embyproxy.MediaPathChange
	for _, item := range t.changes {
		if item.seq > lastSeq {
			out = append(out, item.change)
		}
	}
	return t.upstreamCount > 0, out, t.seq
}

func (t *runChangeTracker) markConsumed(targetKey string, seq int) {
	if t == nil {
		return
	}
	if seq > t.consumedByTarget[targetKey] {
		t.consumedByTarget[targetKey] = seq
	}
}

func embyChangeTargetKey(params embyRefreshActionParams) string {
	return params.configID + "|" + params.mode + "|" + params.libraryID
}

func guanyingChangeTargetKey(params guanyingRefreshActionParams) string {
	return "guanying|" + params.configID + "|" + params.mode + "|" + strconv.FormatInt(params.storageID, 10)
}

func (s *Service) RunAsync(ctx context.Context, id int64, triggerSource string) (map[string]any, error) {
	res := s.submitRun(id, triggerSource, false)
	if res.stopped {
		return nil, domain.Errorf(domain.CodeInternal, "自动联动正在停止")
	}
	return map[string]any{
		"rule_id":        id,
		"submitted":      true,
		"trigger_source": triggerSource,
		"queued":         res.queued,
	}, nil
}

func (s *Service) runRule(queued queuedRun) {
	id, triggerSource := queued.ruleID, queued.triggerSource
	defer s.endRun(id)
	s.mu.Lock()
	parent := s.appCtx
	s.mu.Unlock()
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, 6*time.Hour)
	defer cancel()

	rule, err := s.rules.Get(ctx, id)
	if err != nil {
		s.log.Warn("读取自动化规则失败", "rule_id", id, "err", err)
		return
	}
	if triggerSource != "manual" && rule.Status != domain.AutomationStatusRunning {
		return
	}
	if queued.organize != nil && !matchesOrganizeCompleted(rule, *queued.organize) {
		return
	}
	actions := prepareActions(decodeActions(rule.Actions))
	run := &domain.AutomationRun{
		RuleID:        id,
		TriggerSource: triggerSource,
		Status:        domain.AutomationRunRunning,
		StartedAt:     time.Now(),
		Result:        mustJSON(map[string]any{"steps": []map[string]any{}}),
	}
	runID, err := s.runs.Create(ctx, run)
	if err != nil {
		s.log.Warn("创建自动化运行记录失败", "rule_id", id, "err", err)
		return
	}
	run.ID = runID

	steps := make([]map[string]any, 0, len(actions))
	tracker := newRunChangeTracker()
	previousSuccess := true
	message := "执行完成"
	status := domain.AutomationRunSuccess
	for i, action := range actions {
		if ctx.Err() != nil {
			break
		}
		name := actionDisplayName(action.RuleAction)
		step := map[string]any{
			"index":     i,
			"type":      action.Type,
			"name":      name,
			"condition": normalizedCondition(action.Condition, i),
			"status":    "skipped",
			"success":   true,
			"message":   "条件未满足，已跳过",
		}
		if shouldRunAction(action.Condition, previousSuccess, i) {
			s.setRunningStep(id, i, name, action.Type)
			result := s.executeActionWithTracker(ctx, action, actions[i+1:], tracker)
			for k, v := range result {
				step[k] = v
			}
			ok, _ := step["success"].(bool)
			previousSuccess = ok
			if step["status"] == "failed" {
				status = domain.AutomationRunFailed
				if msg := strings.TrimSpace(anyString(step["message"])); msg != "" {
					message = msg
				}
			}
		}
		steps = append(steps, step)
	}
	if err := ctx.Err(); err != nil {
		status = domain.AutomationRunFailed
		message = "联动执行已中断"
		if err == context.DeadlineExceeded {
			message = "联动执行超时，已中断"
		}
	}
	run.Status = status
	run.Message = message
	run.Result = mustJSON(map[string]any{"steps": steps})
	run.FinishedAt = time.Now()
	// 取消执行后仍需保存记录。
	writeCtx, cancelWrite := context.WithTimeout(context.WithoutCancel(ctx), runStatusWriteTimeout)
	defer cancelWrite()
	if err := s.runs.Update(writeCtx, run); err != nil {
		s.log.Warn("保存联动运行记录失败", "rule_id", id, "run_id", runID, "err", err)
	}
	if err := s.rules.UpdateLastRun(writeCtx, run); err != nil {
		s.log.Warn("保存联动最近一次运行结果失败", "rule_id", id, "run_id", runID, "err", err)
	}
}

func (s *Service) executeAction(ctx context.Context, action preparedAction, following []preparedAction) map[string]any {
	return s.executeActionWithTracker(ctx, action, following, nil)
}

func (s *Service) executeActionWithTracker(ctx context.Context, action preparedAction, following []preparedAction, tracker *runChangeTracker) map[string]any {
	switch action.Type {
	case domain.AutomationActionCacheClear:
		return s.runCacheClear(ctx, following)
	case domain.AutomationActionDelay:
		return s.runDelay(ctx, parseDelaySeconds(action.Params))
	case domain.AutomationActionOrganize:
		return s.runOrganize(ctx, action.organize)
	case domain.AutomationActionStrm:
		return s.runStrm(ctx, action.strm, tracker)
	case domain.AutomationActionStrmScrape:
		return s.runStrmScrape(ctx, parseStrmScrapeActionParams(action.Params), tracker)
	case domain.AutomationActionEmbyRefresh:
		return s.runEmbyRefresh(ctx, parseEmbyRefreshActionParams(action.Params), tracker)
	case domain.AutomationActionEmbyCompleteMediaInfo:
		return s.runEmbyCompleteMediaInfo(ctx, parseEmbyActionParams(action.Params))
	case domain.AutomationActionGuanyingRefresh:
		return s.runGuanyingRefresh(ctx, parseGuanyingRefreshActionParams(action.Params), tracker)
	case domain.AutomationActionFnosScan:
		return s.runFnosLibraryAction(ctx, parseFnosLibraryActionParams(action.Params), false)
	case domain.AutomationActionFnosRefreshMetadata:
		return s.runFnosLibraryAction(ctx, parseFnosLibraryActionParams(action.Params), true)
	default:
		return map[string]any{"status": "failed", "success": false, "message": "动作类型不支持"}
	}
}

func (s *Service) runCacheClear(ctx context.Context, following []preparedAction) map[string]any {
	if s.files == nil {
		return map[string]any{"status": "failed", "success": false, "message": "文件服务未就绪"}
	}
	accountIDs := s.collectCacheClearAccountIDs(ctx, following)
	if len(accountIDs) == 0 {
		return map[string]any{"status": "failed", "success": false, "message": "刷新目录后面需要有整理任务或 STRM 任务"}
	}
	for _, accountID := range accountIDs {
		s.files.InvalidateDirectoryCaches(accountID)
	}
	return map[string]any{
		"status":  "success",
		"success": true,
		"message": fmt.Sprintf("已刷新 %d 个账号的目录缓存", len(accountIDs)),
		"data":    map[string]any{"account_ids": accountIDs},
	}
}

func (s *Service) collectCacheClearAccountIDs(ctx context.Context, actions []preparedAction) []int64 {
	accountIDs := make([]int64, 0)
	seen := make(map[int64]struct{})
	addAccount := func(accountID int64) {
		if accountID <= 0 {
			return
		}
		if _, exists := seen[accountID]; exists {
			return
		}
		seen[accountID] = struct{}{}
		accountIDs = append(accountIDs, accountID)
	}
	for _, action := range actions {
		switch action.Type {
		case domain.AutomationActionOrganize:
			if s.organize == nil || action.organize.taskID == "" {
				continue
			}
			task, err := s.organize.GetTask(ctx, action.organize.taskID)
			if err != nil {
				continue
			}
			accountID := task.AccountID
			if accountID <= 0 {
				accountID = int64(anyInt(decodeMap(task.Config)["account_id"]))
			}
			addAccount(accountID)
		case domain.AutomationActionStrm:
			if s.strm == nil || action.strm.taskID <= 0 {
				continue
			}
			task, err := s.strm.GetTask(ctx, action.strm.taskID)
			if err != nil {
				continue
			}
			addAccount(task.AccountID)
		}
	}
	return accountIDs
}

func (s *Service) runDelay(ctx context.Context, seconds int) map[string]any {
	timer := time.NewTimer(time.Duration(seconds) * time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return map[string]any{"status": "failed", "success": false, "message": "等待被取消"}
	case <-timer.C:
		return map[string]any{"status": "success", "success": true, "message": fmt.Sprintf("已等待 %d 秒", seconds), "data": map[string]any{"seconds": seconds}}
	}
}

func (s *Service) runOrganize(ctx context.Context, params organizeActionParams) map[string]any {
	taskID := params.taskID
	if taskID == "" {
		return map[string]any{"status": "failed", "success": false, "message": "未选择整理任务"}
	}
	task, err := s.organize.GetTask(ctx, taskID)
	if err != nil {
		return map[string]any{"status": "failed", "success": false, "message": err.Error()}
	}
	if s.organize.IsRunning(taskID) {
		return map[string]any{"status": "failed", "success": false, "message": "整理任务正在执行中"}
	}
	startedAt := time.Now()
	if _, err := s.organize.RunTaskForAutomation(ctx, taskID); err != nil {
		return map[string]any{"status": "failed", "success": false, "message": err.Error()}
	}
	for s.organize.IsRunning(taskID) {
		select {
		case <-ctx.Done():
			return map[string]any{"status": "failed", "success": false, "message": "整理任务等待被取消"}
		case <-time.After(2 * time.Second):
		}
	}
	updated, err := s.organize.GetTask(ctx, taskID)
	if err != nil {
		return map[string]any{"status": "failed", "success": false, "message": err.Error()}
	}
	summary := decodeMap(updated.LastRunResult)
	fresh := !updated.LastRunAt.IsZero() && !updated.LastRunAt.Before(startedAt.Add(-time.Second))
	outcome := evaluateOrganizeAction(summary, params.maxRiskPercent, fresh && updated.Status != domain.MediaOrganizeStatusError)
	return map[string]any{
		"status":  ternaryStatus(outcome.success),
		"success": outcome.success,
		"message": outcome.message,
		"data": map[string]any{
			"task_id":          task.ID,
			"name":             task.TaskName,
			"summary":          summary,
			"risk_percent":     outcome.riskPercent,
			"max_risk_percent": outcome.maxRiskPercent,
			"abnormal_skipped": outcome.abnormalSkipped,
			"normal_skipped":   outcome.normalSkipped,
			"risk_total":       outcome.riskTotal,
		},
	}
}

type organizeActionOutcome struct {
	success         bool
	message         string
	riskPercent     float64
	maxRiskPercent  int
	abnormalSkipped int
	normalSkipped   int
	riskTotal       int
}

func evaluateOrganizeAction(summary map[string]any, maxRisk int, runCompleted bool) organizeActionOutcome {
	total := max(0, anyInt(summary["total"]))
	failed := max(0, anyInt(summary["failed"]))
	skipped := max(0, anyInt(summary["skipped"]))
	normalSkipped := max(0, anyInt(summary["normal_skipped"]))
	abnormalSkipped := max(0, skipped-normalSkipped)
	if summary["abnormal_skipped"] != nil {
		abnormalSkipped = max(0, anyInt(summary["abnormal_skipped"]))
	}
	riskTotal := max(0, total-normalSkipped)
	risk := 0.0
	if riskTotal > 0 {
		risk = math.Round(float64(failed+abnormalSkipped)/float64(riskTotal)*10000) / 100
	}
	stopped, _ := summary["stopped"].(bool)
	success := runCompleted && !stopped && failed == 0 && risk <= float64(maxRisk)
	message := "整理完成，异常比例 " + strconv.FormatFloat(risk, 'f', -1, 64) + "%"
	switch {
	case !runCompleted:
		message = "整理任务未正常完成"
	case stopped:
		message = "整理任务已停止"
	case failed > 0:
		message = fmt.Sprintf("整理存在失败项：%d 个", failed)
	case risk > float64(maxRisk):
		message = fmt.Sprintf("整理异常比例 %s%% 超过允许值 %d%%", strconv.FormatFloat(risk, 'f', -1, 64), maxRisk)
	}
	if abnormalSkipped > 0 {
		message += fmt.Sprintf("（需关注 %d 项 / 需处理 %d 项，详情见整理日志）", abnormalSkipped, riskTotal)
	}
	return organizeActionOutcome{
		success:         success,
		message:         message,
		riskPercent:     risk,
		maxRiskPercent:  maxRisk,
		abnormalSkipped: abnormalSkipped,
		normalSkipped:   normalSkipped,
		riskTotal:       riskTotal,
	}
}

func (s *Service) runStrm(ctx context.Context, params strmScanParams, tracker *runChangeTracker) map[string]any {
	taskID := params.taskID
	if taskID <= 0 {
		return map[string]any{"status": "failed", "success": false, "message": "未选择 STRM 任务"}
	}
	if _, err := s.strm.GetTask(ctx, taskID); err != nil {
		return map[string]any{"status": "failed", "success": false, "message": err.Error()}
	}
	startedAt := time.Now()
	beforeSeq := s.strm.ScanChangeSeq(taskID)
	if _, err := s.strm.RunTaskNow(ctx, taskID, params.runMode, domain.StrmRunAutomation); err != nil {
		return map[string]any{"status": "failed", "success": false, "message": err.Error()}
	}
	for s.strm.IsTaskRunning(taskID) {
		select {
		case <-ctx.Done():
			return map[string]any{"status": "failed", "success": false, "message": "STRM 任务等待被取消"}
		case <-time.After(2 * time.Second):
		}
	}
	updated, err := s.strm.GetTask(ctx, taskID)
	if err != nil {
		return map[string]any{"status": "failed", "success": false, "message": err.Error()}
	}
	success := !updated.LastScan.IsZero() && !updated.LastScan.Before(startedAt.Add(-time.Second)) &&
		updated.LastScanStatus != "failed" && updated.LastScanStatus != "stopped"
	changedCount := 0
	if success {
		if report, ok := s.strm.LastScanChangesAfter(taskID, beforeSeq); ok {
			tracker.recordUpstream(report.Changes)
			changedCount = len(report.Changes)
		}
	}
	message := "STRM 任务执行完成"
	if !success {
		if updated.LastScanStatus == "stopped" {
			message = "STRM 任务已停止"
		} else if msg := strings.TrimSpace(updated.ErrorMessage); msg != "" {
			message = msg
		} else {
			message = "STRM 任务执行失败"
		}
	}
	return map[string]any{
		"status":  ternaryStatus(success),
		"success": success,
		"message": message,
		"data": map[string]any{
			"task_id":          updated.ID,
			"name":             updated.Name,
			"last_scan_status": updated.LastScanStatus,
			"changed_count":    changedCount,
		},
	}
}

func (s *Service) runStrmScrape(ctx context.Context, params strmScrapeActionParams, tracker *runChangeTracker) map[string]any {
	if s.strmScrape == nil {
		return map[string]any{"status": "failed", "success": false, "message": "STRM 刮削服务未就绪"}
	}
	taskID := params.taskID
	if taskID <= 0 {
		return map[string]any{"status": "failed", "success": false, "message": "未选择 STRM 任务"}
	}
	task, err := s.strm.GetTask(ctx, taskID)
	if err != nil {
		return map[string]any{"status": "failed", "success": false, "message": err.Error()}
	}
	beforeSeq := s.strmScrape.RunChangeSeq(taskID)
	req := strmscrape.RunRequest{
		StrmTaskID: taskID,
		WriteMode:  params.writeMode,
	}
	if err := s.strmScrape.RunAsync(ctx, req); err != nil {
		return map[string]any{"status": "failed", "success": false, "message": err.Error()}
	}
	for {
		progress := s.strmScrape.GetProgress()
		if !progress.Running {
			status, success := strmScrapeOutcome(progress, params.failurePolicy)
			changedCount := 0
			if success {
				if report, ok := s.strmScrape.LastRunChangesAfter(taskID, beforeSeq); ok {
					tracker.recordUpstream(report.Changes)
					changedCount = len(report.Changes)
				}
			}
			message := strings.TrimSpace(progress.Message)
			if message == "" {
				if strings.TrimSpace(progress.Error) == "" {
					message = "本地 STRM 元数据生成完成"
				} else {
					message = "本地 STRM 元数据生成失败"
				}
			}
			if errMsg := strings.TrimSpace(progress.Error); errMsg != "" {
				message = errMsg
			} else if status == "partial" {
				message = fmt.Sprintf("%s（按设置继续联动）", message)
			}
			return map[string]any{
				"status":  status,
				"success": success,
				"message": message,
				"data": map[string]any{
					"task_id":        task.ID,
					"name":           task.Name,
					"total":          progress.Total,
					"done":           progress.Done,
					"skipped":        progress.Skipped,
					"failed":         progress.Failed,
					"failure_policy": params.failurePolicy,
					"changed_count":  changedCount,
				},
			}
		}
		select {
		case <-ctx.Done():
			return map[string]any{"status": "failed", "success": false, "message": "本地 STRM 元数据生成等待被取消"}
		case <-time.After(2 * time.Second):
		}
	}
}

func strmScrapeOutcome(progress strmscrape.Progress, policy string) (string, bool) {
	if strings.TrimSpace(progress.Error) != "" {
		return "failed", false
	}
	if progress.Failed <= 0 {
		return "success", true
	}
	allFailed := progress.Done-progress.Failed <= 0
	if policy == strmScrapeFailurePolicyAnyFailed ||
		(policy == strmScrapeFailurePolicyAllFailed && allFailed) {
		return "failed", false
	}
	return "partial", true
}

func (s *Service) runEmbyRefresh(ctx context.Context, params embyRefreshActionParams, tracker *runChangeTracker) map[string]any {
	if s.emby == nil {
		return map[string]any{"status": "failed", "success": false, "message": "Emby/Jellyfin 服务未就绪"}
	}
	req := embyproxy.RefreshRequest{
		ConfigID:     params.configID,
		Mode:         params.mode,
		LibraryID:    params.libraryID,
		ScanMode:     params.scanMode,
		FallbackMode: params.fallbackMode,
	}
	targetKey := embyChangeTargetKey(params)
	consumedSeq := 0
	if params.scanMode == embyproxy.ScanModeIncremental {
		req.HasUpstream, req.Changes, consumedSeq = tracker.pendingFor(targetKey)
	}
	result, err := s.emby.RefreshLibrary(ctx, req)
	if err != nil {
		return map[string]any{"status": "failed", "success": false, "message": err.Error()}
	}
	if params.scanMode == embyproxy.ScanModeIncremental {
		tracker.markConsumed(targetKey, consumedSeq)
	}
	message := formatEmbyRefreshMessage(result)
	data := map[string]any{
		"emby_id":      result.ConfigID,
		"emby_name":    result.ConfigName,
		"mode":         result.Mode,
		"scan_mode":    params.scanMode,
		"task_id":      result.TaskID,
		"library_id":   result.LibraryID,
		"library_name": result.LibraryName,
	}
	if result.PathsCount > 0 {
		data["paths_count"] = result.PathsCount
	}
	if len(result.SamplePaths) > 0 {
		data["sample_paths"] = result.SamplePaths
	}
	if result.Fallback {
		data["fallback"] = true
	}
	if result.FallbackReason != "" {
		data["fallback_reason"] = result.FallbackReason
	}
	if result.SkipReason != "" {
		data["skip_reason"] = result.SkipReason
	}
	return map[string]any{
		"status":  "success",
		"success": true,
		"message": message,
		"data":    data,
	}
}

func formatEmbyRefreshMessage(result embyproxy.RefreshResult) string {
	switch result.Mode {
	case "path":
		if result.LibraryName != "" {
			return fmt.Sprintf("已按路径通知 Emby/Jellyfin 增量扫描（%s，%d 个路径）", result.LibraryName, result.PathsCount)
		}
		return fmt.Sprintf("已按路径通知 Emby/Jellyfin 增量扫描（%d 个路径）", result.PathsCount)
	case "skipped":
		if msg := strings.TrimSpace(result.SkipReason); msg != "" {
			return msg
		}
		return "已跳过通知 Emby/Jellyfin"
	case "library":
		if result.Fallback && result.FallbackReason != "" {
			if result.LibraryName != "" {
				return fmt.Sprintf("%s，已降级扫描媒体库：%s", result.FallbackReason, result.LibraryName)
			}
			return result.FallbackReason + "，已降级扫描指定媒体库"
		}
		if result.LibraryName != "" {
			return "已通知 Emby/Jellyfin 扫描媒体库：" + result.LibraryName
		}
		return "已通知 Emby/Jellyfin 扫描指定媒体库"
	default:
		if result.Fallback && result.FallbackReason != "" {
			return result.FallbackReason + "，已降级扫描全部媒体库"
		}
		return "已通知 Emby/Jellyfin 扫描全部媒体库"
	}
}

func (s *Service) runEmbyCompleteMediaInfo(ctx context.Context, params embyActionParams) map[string]any {
	if s.emby == nil {
		return map[string]any{"status": "failed", "success": false, "message": "Emby/Jellyfin 服务未就绪"}
	}
	result, err := s.emby.CompleteMediaInfo(ctx, embyproxy.CompleteMediaInfoRequest{
		ConfigID:  params.configID,
		Mode:      params.mode,
		LibraryID: params.libraryID,
	})
	if err != nil {
		return map[string]any{"status": "failed", "success": false, "message": err.Error()}
	}
	status, success := "success", true
	message := fmt.Sprintf("已检查 %d 个条目，补全 %d 个", result.Scanned, result.Completed)
	if result.Missing == 0 {
		message = fmt.Sprintf("已检查 %d 个条目，媒体信息均完整", result.Scanned)
	} else if result.Failed > 0 || result.TimedOut > 0 || result.Unchanged > 0 {
		status = "partial"
		message = fmt.Sprintf("已检查 %d 个条目，补全 %d 个，仍缺失 %d 个，等待超时 %d 个，失败 %d 个", result.Scanned, result.Completed, result.Unchanged, result.TimedOut, result.Failed)
		if result.TimedOut > 0 {
			message += "；超时条目可能仍在 Emby/Jellyfin 后台处理"
		}
		if len(result.FailedItems) > 0 {
			names := result.FailedItems
			if len(names) > 3 {
				names = names[:3]
			}
			message += "；失败：" + strings.Join(names, "、")
			if len(result.FailedItems) > len(names) {
				message += fmt.Sprintf("等 %d 个", len(result.FailedItems))
			}
		}
		if result.Completed == 0 && result.TimedOut == 0 && result.Unchanged == 0 {
			status, success = "failed", false
		}
	}
	return map[string]any{"status": status, "success": success, "message": message, "data": result}
}

func (s *Service) runGuanyingRefresh(ctx context.Context, params guanyingRefreshActionParams, tracker *runChangeTracker) map[string]any {
	if s.guanying == nil {
		return map[string]any{"status": "failed", "success": false, "message": "观影联动服务未就绪"}
	}
	storageID := params.storageID
	storageName := params.storageName
	if params.mode == guanying.ModeGlobal {
		storageID = 0
		storageName = ""
	}
	req := guanying.RefreshRequest{
		ConfigID:     params.configID,
		Mode:         params.mode,
		StorageID:    storageID,
		StorageName:  storageName,
		ScanMode:     params.scanMode,
		FallbackMode: params.fallbackMode,
	}
	targetKey := guanyingChangeTargetKey(params)
	consumedSeq := 0
	if params.scanMode == guanying.ScanModeIncremental {
		var rawChanges []embyproxy.MediaPathChange
		req.HasUpstream, rawChanges, consumedSeq = tracker.pendingFor(targetKey)
		if len(rawChanges) > 0 {
			changes := make([]guanying.PathChange, 0, len(rawChanges))
			for _, ch := range rawChanges {
				changes = append(changes, guanying.PathChange{
					RelPath:    ch.RelPath,
					TaskRelDir: ch.TaskRelDir,
					UpdateType: ch.UpdateType,
					IsDir:      ch.IsDir,
				})
			}
			req.Changes = changes
		}
	}
	result, err := s.guanying.Refresh(ctx, req)
	if err != nil {
		return map[string]any{"status": "failed", "success": false, "message": err.Error()}
	}
	if params.scanMode == guanying.ScanModeIncremental {
		tracker.markConsumed(targetKey, consumedSeq)
	}
	message := formatGuanyingRefreshMessage(result)
	data := map[string]any{
		"guanying_id":   result.ConfigID,
		"guanying_name": result.ConfigName,
		"mode":          result.Mode,
		"scan_mode":     params.scanMode,
		"storage_id":    result.StorageID,
		"storage_name":  result.StorageName,
	}
	if result.PathsCount > 0 {
		data["paths_count"] = result.PathsCount
	}
	if len(result.SamplePaths) > 0 {
		data["sample_paths"] = result.SamplePaths
	}
	if result.Fallback {
		data["fallback"] = true
	}
	if result.FallbackReason != "" {
		data["fallback_reason"] = result.FallbackReason
	}
	if result.SkipReason != "" {
		data["skip_reason"] = result.SkipReason
	}
	return map[string]any{
		"status":  "success",
		"success": true,
		"message": message,
		"data":    data,
	}
}

func formatGuanyingRefreshMessage(result guanying.RefreshResult) string {
	switch result.Mode {
	case "path":
		if result.StorageName != "" {
			return fmt.Sprintf("已按路径通知观影增量扫描（%s，%d 个路径）", result.StorageName, result.PathsCount)
		}
		return fmt.Sprintf("已按路径通知观影增量扫描（%d 个路径）", result.PathsCount)
	case "skipped":
		if msg := strings.TrimSpace(result.SkipReason); msg != "" {
			return msg
		}
		return "已跳过通知观影"
	case guanying.ModeStorage:
		if result.Fallback && result.FallbackReason != "" {
			if result.StorageName != "" {
				return fmt.Sprintf("%s，已降级扫描观影存储源：%s", result.FallbackReason, result.StorageName)
			}
			return result.FallbackReason + "，已降级扫描指定观影存储源"
		}
		if result.StorageName != "" {
			return "已通知观影扫描存储源：" + result.StorageName
		}
		return "已通知观影扫描指定存储源"
	default:
		if result.Fallback && result.FallbackReason != "" {
			return result.FallbackReason + "，已降级通知观影扫描"
		}
		return "已通知观影按路径映射扫描"
	}
}

func (s *Service) runFnosLibraryAction(ctx context.Context, params fnosLibraryActionParams, refreshMetadata bool) map[string]any {
	if s.fnos == nil {
		return map[string]any{"status": "failed", "success": false, "message": "飞牛影视服务未就绪"}
	}
	var err error
	message := "已通知飞牛影视扫描媒体库"
	if refreshMetadata {
		err = s.fnos.RefreshMetadata(ctx, params.libraryID, params.refreshMode)
		message = "已通知飞牛影视刷新元数据（仅补充缺失项）"
		if params.refreshMode == 0 {
			message = "已通知飞牛影视刷新元数据（替换全部）"
		}
	} else {
		err = s.fnos.ScanLibrary(ctx, params.libraryID)
	}
	if err != nil {
		return map[string]any{"status": "failed", "success": false, "message": err.Error()}
	}
	if params.libraryName != "" {
		message += "：" + params.libraryName
	}
	return map[string]any{"status": "success", "success": true, "message": message, "data": map[string]any{"library_id": params.libraryID, "library_name": params.libraryName}}
}

type submitRunResult struct {
	queued  bool
	stopped bool
}

func (s *Service) submitRun(ruleID int64, triggerSource string, dedupe bool) submitRunResult {
	return s.enqueueRun(queuedRun{ruleID: ruleID, triggerSource: triggerSource}, dedupe)
}

func (s *Service) enqueueRun(run queuedRun, dedupe bool) submitRunResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping || (s.appCtx != nil && s.appCtx.Err() != nil) {
		return submitRunResult{stopped: true}
	}
	if dedupe && s.pendingCount[run.ruleID] > 0 {
		return submitRunResult{queued: true}
	}
	if !s.startupReady || s.runningRuleID != 0 {
		s.pendingRuns = append(s.pendingRuns, run)
		s.pendingCount[run.ruleID]++
		return submitRunResult{queued: true}
	}
	s.startRunLocked(run)
	return submitRunResult{}
}

func (s *Service) startRunLocked(run queuedRun) {
	s.runningRuleID = run.ruleID
	if s.runDone == nil {
		s.runDone = make(chan struct{})
	}
	go s.runRule(run)
}

func (s *Service) releaseStartupQueue() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping || (s.appCtx != nil && s.appCtx.Err() != nil) {
		return
	}
	s.startupReady = true
	if s.runningRuleID == 0 {
		if next := s.takePendingRunLocked(); next != nil {
			s.startRunLocked(*next)
		}
	}
}

func (s *Service) takePendingRunLocked() *queuedRun {
	if len(s.pendingRuns) == 0 {
		return nil
	}
	queued := s.pendingRuns[0]
	s.pendingRuns = s.pendingRuns[1:]
	if s.pendingCount[queued.ruleID] > 1 {
		s.pendingCount[queued.ruleID]--
	} else {
		delete(s.pendingCount, queued.ruleID)
	}
	return &queued
}

func (s *Service) endRun(ruleID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.runningStep, ruleID)
	if s.runningRuleID != ruleID {
		return
	}
	if !s.stopping && (s.appCtx == nil || s.appCtx.Err() == nil) {
		if next := s.takePendingRunLocked(); next != nil {
			s.startRunLocked(*next)
			return
		}
	}
	s.runningRuleID = 0
	if s.runDone != nil {
		close(s.runDone)
		s.runDone = nil
	}
}

func (s *Service) setRunningStep(ruleID int64, index int, name, actionType string) {
	s.mu.Lock()
	s.runningStep[ruleID] = map[string]any{
		"index": index,
		"name":  name,
		"type":  actionType,
	}
	s.mu.Unlock()
}

func normalizedCondition(v string, index int) string {
	cond := strings.TrimSpace(v)
	if index == 0 {
		return domain.AutomationConditionAlways
	}
	switch cond {
	case domain.AutomationConditionAlways, domain.AutomationConditionPrevSuccess, domain.AutomationConditionPrevFailed:
		return cond
	default:
		return domain.AutomationConditionPrevSuccess
	}
}

func shouldRunAction(condition string, previousSuccess bool, index int) bool {
	switch normalizedCondition(condition, index) {
	case domain.AutomationConditionAlways:
		return true
	case domain.AutomationConditionPrevFailed:
		return !previousSuccess
	default:
		return previousSuccess
	}
}

func actionDisplayName(action RuleAction) string {
	if name := strings.TrimSpace(action.Name); name != "" {
		return name
	}
	switch action.Type {
	case domain.AutomationActionDelay:
		return "等待"
	case domain.AutomationActionOrganize:
		return "目录整理"
	case domain.AutomationActionStrm:
		return "STRM 任务"
	case domain.AutomationActionStrmScrape:
		return "生成本地 STRM 元数据"
	case domain.AutomationActionCacheClear:
		return "刷新目录"
	case domain.AutomationActionEmbyRefresh:
		return "Emby/JF 扫库"
	case domain.AutomationActionEmbyCompleteMediaInfo:
		return "Emby/JF 补媒体信息"
	case domain.AutomationActionGuanyingRefresh:
		return "观影刷库"
	case domain.AutomationActionFnosScan:
		return "飞牛影视扫库"
	case domain.AutomationActionFnosRefreshMetadata:
		return "飞牛影视刷新元数据"
	default:
		return action.Type
	}
}
