package api

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"

	"litepan/internal/domain"
	"litepan/internal/driver"
	"litepan/internal/offlinedownload"
	"litepan/internal/upload"
)

const (
	openOfflineDefaultLimit = 50
	openOfflineMaxLimit     = 200
	openOfflineActivePollMs = 5000
	openOfflineIdlePollMs   = 30000
	maxOpenOfflineJSONBody  = 1 << 20
)

var (
	openOfflineURLPattern     = regexp.MustCompile(`(?i)\b(?:https?|ftp|ed2k|thunder)://\S+|\bmagnet:\?\S+`)
	openOfflineWinPathPattern = regexp.MustCompile(`(^|[^A-Za-z0-9])[A-Za-z]:[\\/]`)
	openOfflineUnixPrefixes   = []string{
		"/tmp/", "/var/", "/private/", "/Users/", "/home/", "/root/",
		"/etc/", "/opt/", "/proc/", "/Volumes/", "/mnt/", "/srv/",
		"/usr/", "/app/", "/data/",
	}
)

type openOfflineCapabilitiesDTO struct {
	offlinedownload.Capabilities
	DeleteSourceFileSupported bool `json:"delete_source_file_supported"`
}

type openOfflineAccountDTO struct {
	ID           int64                       `json:"id"`
	Name         string                      `json:"name"`
	DriverType   string                      `json:"driver_type"`
	Available    bool                        `json:"available"`
	ErrorType    string                      `json:"error_type,omitempty"`
	Capabilities *openOfflineCapabilitiesDTO `json:"capabilities,omitempty"`
}

type openOfflineFolderDTO struct {
	FolderID   string `json:"folder_id"`
	FolderName string `json:"folder_name"`
	ParentID   string `json:"parent_id"`
}

type openOfflineTaskDTO struct {
	TaskID                    string  `json:"task_id"`
	AccountID                 int64   `json:"account_id"`
	AccountName               string  `json:"account_name"`
	DriverType                string  `json:"driver_type"`
	ProviderKind              string  `json:"provider_kind,omitempty"`
	ExecutorType              string  `json:"executor_type,omitempty"`
	SourceKind                string  `json:"source_kind"`
	Source                    string  `json:"source"`
	Name                      string  `json:"name"`
	ProviderTaskID            string  `json:"provider_task_id,omitempty"`
	InfoHash                  string  `json:"info_hash,omitempty"`
	TargetParentID            string  `json:"target_parent_id"`
	TargetDisplayPath         string  `json:"target_display_path"`
	Status                    string  `json:"status"`
	Phase                     string  `json:"phase,omitempty"`
	Progress                  int     `json:"progress"`
	Size                      int64   `json:"size"`
	DownloadedBytes           int64   `json:"downloaded_bytes,omitempty"`
	SpeedBytes                float64 `json:"speed_bytes,omitempty"`
	FileID                    string  `json:"file_id,omitempty"`
	Message                   string  `json:"message"`
	Error                     string  `json:"error,omitempty"`
	RemoteDelete              bool    `json:"remote_delete"`
	DeleteSourceFileSupported bool    `json:"delete_source_file_supported"`
	CreatedAt                 float64 `json:"created_at"`
	UpdatedAt                 float64 `json:"updated_at"`
}

type openOfflineTaskListDTO struct {
	Items          []openOfflineTaskDTO `json:"items"`
	Total          int                  `json:"total"`
	Limit          int                  `json:"limit"`
	Offset         int                  `json:"offset"`
	PollIntervalMs int                  `json:"poll_interval_ms"`
}

type openBatchDeleteOfflineTasksReq struct {
	TaskIDs          []string `json:"task_ids"`
	DeleteSourceFile bool     `json:"delete_source_file"`
}

type openOfflineTaskQuery struct {
	accountID int64
	status    string
	limit     int
	offset    int
	refresh   bool
}

func (h *Handler) requireOfflineKey(next http.Handler) http.Handler {
	return h.requireAPIKey(func(ctx context.Context, key string) error {
		return h.apiKeys.ValidateOffline(ctx, key)
	})(next)
}

func (h *Handler) openOfflineAccounts(w http.ResponseWriter, r *http.Request) {
	if !ensureServiceReady(w, h.accountSvc != nil && h.offlineDownloads != nil) {
		return
	}
	accounts, err := h.accountSvc.ListActive(r.Context())
	if err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	out := make([]openOfflineAccountDTO, 0, len(accounts))
	for _, a := range accounts {
		cap, capErr := h.offlineDownloads.Capabilities(r.Context(), a.ID)
		if capErr != nil {
			requestLogger(r.Context()).Warn("探测账号离线下载能力失败",
				"account_id", a.ID,
				"driver_type", a.DriverType,
				"err", capErr,
			)
			out = append(out, openOfflineAccountDTO{
				ID:         a.ID,
				Name:       a.Name,
				DriverType: a.DriverType,
				Available:  false,
				ErrorType:  openOfflineErrorType(capErr),
			})
			continue
		}
		normalized := toOpenOfflineCapabilitiesDTO(cap, a.DriverType)
		out = append(out, openOfflineAccountDTO{
			ID:           a.ID,
			Name:         a.Name,
			DriverType:   a.DriverType,
			Available:    true,
			Capabilities: &normalized,
		})
	}
	writeOK(w, out)
}

func (h *Handler) openOfflineCapabilities(w http.ResponseWriter, r *http.Request) {
	if !ensureServiceReady(w, h.accountSvc != nil && h.offlineDownloads != nil) {
		return
	}
	accountID, ok := h.openOfflineAccountFromQuery(w, r)
	if !ok {
		return
	}
	cap, err := h.offlineDownloads.Capabilities(r.Context(), accountID)
	if err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	_, driverType, _ := h.accountSvc.LookupUploadAccount(r.Context(), accountID)
	writeOK(w, toOpenOfflineCapabilitiesDTO(cap, driverType))
}

func (h *Handler) openOfflineCreateFolder(w http.ResponseWriter, r *http.Request) {
	if !ensureServiceReady(w, h.accountSvc != nil && h.files != nil) {
		return
	}
	var req createFolderReq
	if err := decodeOpenOfflineJSON(w, r, &req); err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	if err := h.requireOpenOfflineActiveAccount(r.Context(), req.AccountID); err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		h.writeOpenOfflineError(w, domain.Errorf(domain.CodeValidation, "name 不能为空"))
		return
	}
	item, err := h.files.CreateFolder(r.Context(), req.AccountID, req.ParentID, name)
	if err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	writeOK(w, openOfflineFolderDTO{
		FolderID:   item.ID,
		FolderName: item.Name,
		ParentID:   req.ParentID,
	})
}

func (h *Handler) openOfflineAddURLs(w http.ResponseWriter, r *http.Request) {
	if !ensureServiceReady(w, h.accountSvc != nil && h.offlineDownloads != nil) {
		return
	}
	var req addOfflineURLsReq
	if err := decodeOpenOfflineJSON(w, r, &req); err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	if err := h.requireOpenOfflineActiveAccount(r.Context(), req.AccountID); err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	tasks, err := h.offlineDownloads.AddURLs(r.Context(), offlinedownload.AddURLParams{
		AccountID:         req.AccountID,
		ProviderKind:      req.ProviderKind,
		URLs:              req.URLs,
		FileName:          req.FileName,
		TargetParentID:    req.TargetParentID,
		TargetDisplayPath: req.TargetDisplayPath,
	})
	if err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	writeOK(w, h.toOpenOfflineTaskDTOs(tasks))
}

func (h *Handler) openOfflinePrepareTorrent(w http.ResponseWriter, r *http.Request) {
	if !ensureServiceReady(w, h.accountSvc != nil && h.offlineDownloads != nil && h.uploads != nil) {
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxOfflineTorrentSize+(1<<20))
	if err := r.ParseMultipartForm(maxOfflineTorrentSize + (1 << 20)); err != nil {
		h.writeOpenOfflineError(w, domain.Errorf(domain.CodeValidation, "解析 BT 种子失败，文件不能超过 16 MiB"))
		return
	}
	defer func() {
		if r.MultipartForm != nil {
			_ = r.MultipartForm.RemoveAll()
		}
	}()
	accountID, err := strconv.ParseInt(strings.TrimSpace(r.FormValue("account_id")), 10, 64)
	if err != nil || accountID <= 0 {
		h.writeOpenOfflineError(w, domain.Errorf(domain.CodeValidation, "account_id 必须是正整数"))
		return
	}
	if err := h.accountSvc.RequireActive(r.Context(), accountID); err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	file, header, err := r.FormFile("file")
	if err != nil {
		h.writeOpenOfflineError(w, domain.Errorf(domain.CodeValidation, "请选择 .torrent 种子文件"))
		return
	}
	defer file.Close()
	if !strings.HasSuffix(strings.ToLower(strings.TrimSpace(header.Filename)), ".torrent") {
		h.writeOpenOfflineError(w, domain.Errorf(domain.CodeValidation, "只支持 .torrent 种子文件"))
		return
	}
	tempPath, total, err := saveUploadTemp(h.uploads.TempDir(), file, header.Filename)
	if err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	defer os.Remove(tempPath)
	if total <= 0 {
		h.writeOpenOfflineError(w, domain.Errorf(domain.CodeValidation, "BT 种子文件不能为空"))
		return
	}
	if total > maxOfflineTorrentSize {
		h.writeOpenOfflineError(w, domain.Errorf(domain.CodeValidation, "BT 种子文件不能超过 16 MiB"))
		return
	}
	result, err := h.offlineDownloads.PrepareTorrent(r.Context(), accountID, tempPath, header.Filename)
	if err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	writeOK(w, result)
}

func (h *Handler) openOfflineAddTorrent(w http.ResponseWriter, r *http.Request) {
	if !ensureServiceReady(w, h.accountSvc != nil && h.offlineDownloads != nil) {
		return
	}
	var req addOfflineTorrentReq
	if err := decodeOpenOfflineJSON(w, r, &req); err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	if err := h.requireOpenOfflineActiveAccount(r.Context(), req.AccountID); err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	task, err := h.offlineDownloads.AddTorrent(r.Context(), offlinedownload.AddTorrentParams{
		AccountID:         req.AccountID,
		PreparationID:     req.PreparationID,
		Wanted:            req.Wanted,
		TargetParentID:    req.TargetParentID,
		TargetDisplayPath: req.TargetDisplayPath,
		SavePath:          req.SavePath,
	})
	if err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	writeOK(w, h.toOpenOfflineTaskDTO(*task))
}

func (h *Handler) openOfflineListTasks(w http.ResponseWriter, r *http.Request) {
	if !ensureServiceReady(w, h.accountSvc != nil && h.offlineDownloads != nil) {
		return
	}
	q, err := parseOpenOfflineTaskQuery(r)
	if err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	var activeIDs map[int64]struct{}
	if q.accountID > 0 {
		if err := h.accountSvc.RequireActive(r.Context(), q.accountID); err != nil {
			h.writeOpenOfflineError(w, err)
			return
		}
		tasks, err := h.offlineDownloads.List(r.Context(), q.accountID, q.refresh)
		if err != nil {
			h.writeOpenOfflineError(w, err)
			return
		}
		writeOK(w, h.buildOpenOfflineTaskList(r.Context(), tasks, q.accountID, nil, q))
		return
	}
	accounts, err := h.accountSvc.ListActive(r.Context())
	if err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	activeIDs = make(map[int64]struct{}, len(accounts))
	for _, a := range accounts {
		activeIDs[a.ID] = struct{}{}
	}
	if q.refresh {
		for _, a := range accounts {
			if refErr := h.offlineDownloads.Refresh(r.Context(), a.ID, false); refErr != nil {
				requestLogger(r.Context()).Warn("刷新离线下载任务失败", "account_id", a.ID, "err", refErr)
			}
		}
	}
	tasks, err := h.offlineDownloads.List(r.Context(), 0, false)
	if err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	writeOK(w, h.buildOpenOfflineTaskList(r.Context(), tasks, 0, activeIDs, q))
}

func (h *Handler) openOfflineGetTask(w http.ResponseWriter, r *http.Request) {
	if !ensureServiceReady(w, h.accountSvc != nil && h.offlineDownloads != nil) {
		return
	}
	taskID := strings.TrimSpace(chi.URLParam(r, "taskID"))
	task, err := h.offlineDownloads.Get(r.Context(), taskID)
	if err != nil {
		if ae, ok := domain.AsAppError(err); ok && ae.Code == domain.CodeNotFound {
			if handoff, found := h.findOpenOfflineHandoffTask(r.Context(), taskID); found {
				if activeErr := h.accountSvc.RequireActive(r.Context(), handoff.AccountID); activeErr != nil {
					h.writeOpenOfflineError(w, activeErr)
					return
				}
				writeOK(w, handoff)
				return
			}
		}
		h.writeOpenOfflineError(w, err)
		return
	}
	if err := h.accountSvc.RequireActive(r.Context(), task.AccountID); err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	writeOK(w, h.toOpenOfflineTaskDTO(*task))
}

func (h *Handler) openOfflineRefreshTasks(w http.ResponseWriter, r *http.Request) {
	if !ensureServiceReady(w, h.accountSvc != nil && h.offlineDownloads != nil) {
		return
	}
	q, err := parseOpenOfflineTaskQuery(r)
	if err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	if q.accountID > 0 {
		if err := h.accountSvc.RequireActive(r.Context(), q.accountID); err != nil {
			h.writeOpenOfflineError(w, err)
			return
		}
		if err := h.offlineDownloads.Refresh(r.Context(), q.accountID, true); err != nil {
			h.writeOpenOfflineError(w, err)
			return
		}
		tasks, err := h.offlineDownloads.List(r.Context(), q.accountID, false)
		if err != nil {
			h.writeOpenOfflineError(w, err)
			return
		}
		writeOK(w, h.buildOpenOfflineTaskList(r.Context(), tasks, q.accountID, nil, q))
		return
	}
	accounts, err := h.accountSvc.ListActive(r.Context())
	if err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	activeIDs := make(map[int64]struct{}, len(accounts))
	for _, a := range accounts {
		activeIDs[a.ID] = struct{}{}
		if refErr := h.offlineDownloads.Refresh(r.Context(), a.ID, true); refErr != nil {
			requestLogger(r.Context()).Warn("强制刷新离线下载任务失败", "account_id", a.ID, "err", refErr)
		}
	}
	tasks, err := h.offlineDownloads.List(r.Context(), 0, false)
	if err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	writeOK(w, h.buildOpenOfflineTaskList(r.Context(), tasks, 0, activeIDs, q))
}

func (h *Handler) openOfflineDeleteTask(w http.ResponseWriter, r *http.Request) {
	if !ensureServiceReady(w, h.accountSvc != nil && h.offlineDownloads != nil) {
		return
	}
	deleteSourceFile, err := parseOptionalBoolQuery(r, "delete_source_file", false)
	if err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	taskID := strings.TrimSpace(chi.URLParam(r, "taskID"))
	if err := h.deleteOpenOfflineTask(r.Context(), taskID, deleteSourceFile, nil); err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	writeOK(w, map[string]any{"task_id": taskID})
}

func (h *Handler) openOfflineBatchDeleteTasks(w http.ResponseWriter, r *http.Request) {
	if !ensureServiceReady(w, h.accountSvc != nil && h.offlineDownloads != nil) {
		return
	}
	var req openBatchDeleteOfflineTasksReq
	if err := decodeOpenOfflineJSON(w, r, &req); err != nil {
		h.writeOpenOfflineError(w, err)
		return
	}
	result := offlinedownload.BatchDeleteResult{
		DeletedTaskIDs: make([]string, 0, len(req.TaskIDs)),
		FailedTaskIDs:  make([]string, 0),
		FailedMessages: make(map[string]string),
	}
	seen := make(map[string]struct{}, len(req.TaskIDs))
	activeCache := make(map[int64]error)
	for _, rawID := range req.TaskIDs {
		id := strings.TrimSpace(rawID)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		if err := h.deleteOpenOfflineTask(r.Context(), id, req.DeleteSourceFile, activeCache); err != nil {
			requestLogger(r.Context()).Warn("Open API 批量删除离线下载任务失败",
				"task_id", id,
				"err", err,
			)
			result.FailedTaskIDs = append(result.FailedTaskIDs, id)
			result.FailedMessages[id] = h.openOfflineErrorMessage(err)
			continue
		}
		result.DeletedTaskIDs = append(result.DeletedTaskIDs, id)
	}
	writeOK(w, result)
}

func (h *Handler) deleteOpenOfflineTask(ctx context.Context, taskID string, deleteSourceFile bool, activeCache map[int64]error) error {
	checkActive := func(accountID int64) error {
		if activeCache != nil {
			if cachedErr, ok := activeCache[accountID]; ok {
				return cachedErr
			}
		}
		err := h.accountSvc.RequireActive(ctx, accountID)
		if activeCache != nil {
			activeCache[accountID] = err
		}
		return err
	}

	task, err := h.offlineDownloads.Get(ctx, taskID)
	if err == nil {
		if activeErr := checkActive(task.AccountID); activeErr != nil {
			return activeErr
		}
		return h.offlineDownloads.DeleteWithOptions(ctx, taskID, deleteSourceFile)
	}
	if ae, ok := domain.AsAppError(err); !ok || ae.Code != domain.CodeNotFound {
		return err
	}
	handoffTasks := h.findOpenOfflineHandoffGroup(ctx, taskID)
	if len(handoffTasks) == 0 {
		return err
	}
	if activeErr := checkActive(handoffTasks[0].AccountID); activeErr != nil {
		return activeErr
	}
	uploadIDs := make([]string, 0, len(handoffTasks))
	for _, u := range handoffTasks {
		uploadIDs = append(uploadIDs, u.TaskID)
	}
	res := h.uploads.BatchDelete(ctx, uploadIDs, deleteSourceFile, deleteSourceFile)
	if len(res.FailedTaskIDs) > 0 {
		msg := strings.TrimSpace(res.FailedMessages[res.FailedTaskIDs[0]])
		if msg == "" || containsHostPath(msg, h.openOfflineHostPaths()) {
			return domain.Errf(domain.CodeDriverError)
		}
		return domain.Errorf(domain.CodeDriverError, "%s", msg)
	}
	return nil
}

func (h *Handler) openOfflineAccountFromQuery(w http.ResponseWriter, r *http.Request) (int64, bool) {
	accountID, err := parseQueryInt64(r, "account_id")
	if err != nil || accountID <= 0 {
		h.writeOpenOfflineError(w, domain.Errorf(domain.CodeValidation, "account_id 必须是正整数"))
		return 0, false
	}
	if err := h.accountSvc.RequireActive(r.Context(), accountID); err != nil {
		h.writeOpenOfflineError(w, err)
		return 0, false
	}
	return accountID, true
}

func (h *Handler) requireOpenOfflineActiveAccount(ctx context.Context, accountID int64) error {
	if accountID <= 0 {
		return domain.Errorf(domain.CodeValidation, "account_id 必须是正整数")
	}
	return h.accountSvc.RequireActive(ctx, accountID)
}

func decodeOpenOfflineJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxOpenOfflineJSONBody)
	return decodeJSON(r, dst)
}

func parseOpenOfflineTaskQuery(r *http.Request) (openOfflineTaskQuery, error) {
	q := openOfflineTaskQuery{
		status: "all",
		limit:  openOfflineDefaultLimit,
		offset: 0,
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("account_id")); raw != "" {
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || id <= 0 {
			return q, domain.Errorf(domain.CodeValidation, "account_id 必须是正整数")
		}
		q.accountID = id
	}
	if raw := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("status"))); raw != "" {
		switch raw {
		case "all", "active",
			driver.OfflineStatusPending, driver.OfflineStatusRunning,
			driver.OfflineStatusRetrying, driver.OfflineStatusSuccess,
			driver.OfflineStatusFailed:
			q.status = raw
		default:
			return q, domain.Errorf(domain.CodeValidation, "非法 status：%s", raw)
		}
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		limit, err := strconv.Atoi(raw)
		if err != nil || limit <= 0 {
			return q, domain.Errorf(domain.CodeValidation, "limit 必须是正整数")
		}
		if limit > openOfflineMaxLimit {
			limit = openOfflineMaxLimit
		}
		q.limit = limit
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("offset")); raw != "" {
		offset, err := strconv.Atoi(raw)
		if err != nil || offset < 0 {
			return q, domain.Errorf(domain.CodeValidation, "offset 不能为负数")
		}
		q.offset = offset
	}
	refresh, err := parseOptionalBoolQuery(r, "refresh", false)
	if err != nil {
		return q, err
	}
	q.refresh = refresh
	return q, nil
}

func parseOptionalBoolQuery(r *http.Request, name string, defaultVal bool) (bool, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(name))
	if raw == "" {
		return defaultVal, nil
	}
	if strings.EqualFold(raw, "true") || raw == "1" {
		return true, nil
	}
	if strings.EqualFold(raw, "false") || raw == "0" {
		return false, nil
	}
	return false, domain.Errorf(domain.CodeValidation, "非法 %s：%s", name, raw)
}

func (h *Handler) buildOpenOfflineTaskList(ctx context.Context, tasks []offlinedownload.Task, accountID int64, activeIDs map[int64]struct{}, q openOfflineTaskQuery) openOfflineTaskListDTO {
	existingIDs := make(map[string]struct{}, len(tasks))
	combined := make([]openOfflineTaskDTO, 0, len(tasks))
	for _, task := range tasks {
		existingIDs[task.TaskID] = struct{}{}
		combined = append(combined, h.toOpenOfflineTaskDTO(task))
	}
	handoffs := h.collectOpenOfflineHandoffTasks(ctx, accountID, existingIDs)
	combined = append(combined, handoffs...)
	sort.Slice(combined, func(i, j int) bool {
		if combined[i].CreatedAt != combined[j].CreatedAt {
			return combined[i].CreatedAt > combined[j].CreatedAt
		}
		return combined[i].TaskID > combined[j].TaskID
	})

	hasActive := false
	filtered := make([]openOfflineTaskDTO, 0, len(combined))
	for _, task := range combined {
		if activeIDs != nil {
			if _, ok := activeIDs[task.AccountID]; !ok {
				continue
			}
		}
		if isActiveOfflineStatus(task.Status) {
			hasActive = true
		}
		if matchesOpenOfflineStatus(task.Status, q.status) {
			filtered = append(filtered, task)
		}
	}
	total := len(filtered)
	start := min(q.offset, total)
	end := min(start+q.limit, total)
	pollMs := openOfflineIdlePollMs
	if hasActive {
		pollMs = openOfflineActivePollMs
	}
	return openOfflineTaskListDTO{
		Items:          filtered[start:end],
		Total:          total,
		Limit:          q.limit,
		Offset:         q.offset,
		PollIntervalMs: pollMs,
	}
}

func isActiveOfflineStatus(status string) bool {
	return status == driver.OfflineStatusPending ||
		status == driver.OfflineStatusRunning ||
		status == driver.OfflineStatusRetrying
}

func matchesOpenOfflineStatus(status, filter string) bool {
	switch filter {
	case "", "all":
		return true
	case "active":
		return isActiveOfflineStatus(status)
	default:
		return status == filter
	}
}

func supportsNativeDeleteSourceFile(driverType string, remoteDelete bool) bool {
	return remoteDelete && strings.EqualFold(strings.TrimSpace(driverType), "115_Open")
}

func toOpenOfflineCapabilitiesDTO(cap offlinedownload.Capabilities, driverType string) openOfflineCapabilitiesDTO {
	if cap.URLSchemes == nil {
		cap.URLSchemes = []string{}
	}
	if cap.BuiltinURLSchemes == nil {
		cap.BuiltinURLSchemes = []string{}
	}
	return openOfflineCapabilitiesDTO{
		Capabilities:              cap,
		DeleteSourceFileSupported: supportsNativeDeleteSourceFile(driverType, cap.RemoteDelete),
	}
}

func (h *Handler) toOpenOfflineTaskDTOs(tasks []offlinedownload.Task) []openOfflineTaskDTO {
	out := make([]openOfflineTaskDTO, 0, len(tasks))
	for _, t := range tasks {
		out = append(out, h.toOpenOfflineTaskDTO(t))
	}
	return out
}

func (h *Handler) toOpenOfflineTaskDTO(t offlinedownload.Task) openOfflineTaskDTO {
	var extra []string
	if p := strings.TrimSpace(t.LocalTempPath); p != "" {
		extra = append(extra, p)
		if dir := filepath.Dir(p); dir != "" && dir != "." && dir != string(filepath.Separator) {
			extra = append(extra, dir)
		}
	}
	hostPaths := h.openOfflineHostPaths(extra...)
	msg := t.Message
	if containsHostPath(msg, hostPaths) {
		msg = "任务处理异常"
	}
	errText := t.Error
	if containsHostPath(errText, hostPaths) {
		errText = "离线下载失败，请查看服务端日志"
	}
	deleteSourceSupported := t.ProviderKind != offlinedownload.ProviderBuiltin &&
		supportsNativeDeleteSourceFile(t.DriverType, t.RemoteDelete)
	return openOfflineTaskDTO{
		TaskID:                    t.TaskID,
		AccountID:                 t.AccountID,
		AccountName:               t.AccountName,
		DriverType:                t.DriverType,
		ProviderKind:              t.ProviderKind,
		ExecutorType:              t.ExecutorType,
		SourceKind:                t.SourceKind,
		Source:                    t.Source,
		Name:                      t.Name,
		ProviderTaskID:            t.ProviderTaskID,
		InfoHash:                  t.InfoHash,
		TargetParentID:            t.TargetParentID,
		TargetDisplayPath:         t.TargetDisplayPath,
		Status:                    t.Status,
		Phase:                     t.Phase,
		Progress:                  t.Progress,
		Size:                      t.Size,
		DownloadedBytes:           t.DownloadedBytes,
		SpeedBytes:                t.SpeedBytes,
		FileID:                    t.FileID,
		Message:                   msg,
		Error:                     errText,
		RemoteDelete:              t.RemoteDelete,
		DeleteSourceFileSupported: deleteSourceSupported,
		CreatedAt:                 t.CreatedAt,
		UpdatedAt:                 t.UpdatedAt,
	}
}

const openOfflineHandoffPrefix = "offline-handoff:"

func parseOpenOfflineHandoffClientID(clientTaskID string) (string, bool) {
	trimmed := strings.TrimSpace(clientTaskID)
	if !strings.HasPrefix(trimmed, openOfflineHandoffPrefix) {
		return "", false
	}
	rest := trimmed[len(openOfflineHandoffPrefix):]
	idx := strings.LastIndexByte(rest, ':')
	if idx <= 0 || idx == len(rest)-1 {
		return "", false
	}
	if n, err := strconv.Atoi(rest[idx+1:]); err != nil || n < 0 {
		return "", false
	}
	return rest[:idx], true
}

func (h *Handler) collectOpenOfflineHandoffTasks(ctx context.Context, accountID int64, skipTaskIDs map[string]struct{}) []openOfflineTaskDTO {
	if h.uploads == nil {
		return nil
	}
	uploads := h.uploads.List(ctx, accountID)
	if len(uploads) == 0 {
		return nil
	}
	groups := make(map[string][]upload.Task)
	order := make([]string, 0)
	for _, u := range uploads {
		if u.SourceType != upload.SourceTypeOfflineHandoff {
			continue
		}
		groupID, ok := parseOpenOfflineHandoffClientID(u.ClientTaskID)
		if !ok {
			continue
		}
		if skipTaskIDs != nil {
			if _, exists := skipTaskIDs[groupID]; exists {
				continue
			}
		}
		if _, seen := groups[groupID]; !seen {
			order = append(order, groupID)
		}
		groups[groupID] = append(groups[groupID], u)
	}
	out := make([]openOfflineTaskDTO, 0, len(order))
	for _, groupID := range order {
		out = append(out, h.aggregateOpenOfflineHandoffGroup(groupID, groups[groupID]))
	}
	return out
}

func (h *Handler) findOpenOfflineHandoffGroup(ctx context.Context, taskID string) []upload.Task {
	if h.uploads == nil || strings.TrimSpace(taskID) == "" {
		return nil
	}
	uploads := h.uploads.List(ctx, 0)
	var matched []upload.Task
	for _, u := range uploads {
		if u.SourceType != upload.SourceTypeOfflineHandoff {
			continue
		}
		if groupID, ok := parseOpenOfflineHandoffClientID(u.ClientTaskID); ok && groupID == taskID {
			matched = append(matched, u)
		}
	}
	return matched
}

func (h *Handler) findOpenOfflineHandoffTask(ctx context.Context, taskID string) (openOfflineTaskDTO, bool) {
	group := h.findOpenOfflineHandoffGroup(ctx, taskID)
	if len(group) == 0 {
		return openOfflineTaskDTO{}, false
	}
	return h.aggregateOpenOfflineHandoffGroup(taskID, group), true
}

func (h *Handler) aggregateOpenOfflineHandoffGroup(groupID string, group []upload.Task) openOfflineTaskDTO {
	first := group[0]
	var (
		totalBytes      int64
		uploadedBytes   int64
		speedBytes      float64
		activeCount     int
		doneCount       int
		failedTask      *upload.Task
		minCreatedAt    = first.CreatedAt
		maxUpdatedAt    = first.UpdatedAt
		shallowest      = first
		shallowestDepth = openOfflinePathDepth(first.TargetDisplayPath)
		extraPaths      []string
	)
	for i := range group {
		u := &group[i]
		totalBytes += u.TotalBytes
		done := u.Status == upload.StatusSuccess || u.Status == upload.StatusSkipped
		if done {
			doneCount++
			if u.UploadedBytes < u.TotalBytes {
				uploadedBytes += u.TotalBytes
			} else {
				uploadedBytes += u.UploadedBytes
			}
		} else {
			uploadedBytes += u.UploadedBytes
		}
		if u.Status == upload.StatusPending || u.Status == upload.StatusRunning {
			activeCount++
			speedBytes += u.SpeedBytesPerSecond
		} else if !done && failedTask == nil {
			failedTask = u
		}
		if u.CreatedAt > 0 && (minCreatedAt == 0 || u.CreatedAt < minCreatedAt) {
			minCreatedAt = u.CreatedAt
		}
		if u.UpdatedAt > maxUpdatedAt {
			maxUpdatedAt = u.UpdatedAt
		}
		if d := openOfflinePathDepth(u.TargetDisplayPath); d < shallowestDepth {
			shallowestDepth = d
			shallowest = *u
		}
		if p := strings.TrimSpace(u.CleanupLocalPath); p != "" {
			extraPaths = append(extraPaths, p)
		}
	}

	name := first.FileName
	targetParentID := first.TargetPath
	targetDisplayPath := normalizeOpenOfflineDisplayPath(first.TargetDisplayPath)
	fileID := ""
	if len(group) == 1 {
		if fid, ok := first.Result["file_id"].(string); ok {
			fileID = fid
		}
	} else {
		minPath := normalizeOpenOfflineDisplayPath(shallowest.TargetDisplayPath)
		if base := path.Base(minPath); base != "" && base != "/" && base != "." {
			name = base
			targetDisplayPath = normalizeOpenOfflineDisplayPath(path.Dir(minPath))
		}
		targetParentID = shallowest.TargetPath
	}

	hostPaths := h.openOfflineHostPaths(extraPaths...)
	sanitizeMsg := func(s, fallback string) string {
		trimmed := strings.TrimSpace(s)
		if trimmed == "" {
			return fallback
		}
		if containsHostPath(trimmed, hostPaths) {
			return fallback
		}
		return trimmed
	}

	status := driver.OfflineStatusSuccess
	phase := offlinedownload.PhaseDone
	progress := 100
	message := "离线下载并上传完成"
	errText := ""

	if activeCount > 0 {
		status = driver.OfflineStatusRunning
		phase = "uploading"
		if totalBytes > 0 {
			progress = int(uploadedBytes * 100 / totalBytes)
			if progress < 0 {
				progress = 0
			}
			if progress > 99 {
				progress = 99
			}
		} else {
			progress = 0
		}
		if len(group) == 1 {
			message = sanitizeMsg(first.Message, "正在上传至网盘")
		} else {
			message = fmt.Sprintf("正在上传至网盘 (%d/%d)", doneCount, len(group))
		}
	} else if failedTask != nil {
		status = driver.OfflineStatusFailed
		phase = "uploading"
		if totalBytes > 0 {
			progress = int(uploadedBytes * 100 / totalBytes)
			if progress < 0 {
				progress = 0
			}
			if progress > 99 {
				progress = 99
			}
		} else {
			progress = 0
		}
		message = sanitizeMsg(failedTask.Message, "上传至网盘失败")
		errText = sanitizeMsg(failedTask.Error, "离线下载上传失败，请查看服务端日志")
	} else {
		uploadedBytes = totalBytes
	}

	return openOfflineTaskDTO{
		TaskID:                    groupID,
		AccountID:                 first.AccountID,
		AccountName:               first.AccountName,
		DriverType:                first.DriverType,
		ProviderKind:              offlinedownload.ProviderBuiltin,
		SourceKind:                offlinedownload.SourceURL,
		Name:                      name,
		TargetParentID:            targetParentID,
		TargetDisplayPath:         targetDisplayPath,
		Status:                    status,
		Phase:                     phase,
		Progress:                  progress,
		Size:                      totalBytes,
		DownloadedBytes:           uploadedBytes,
		SpeedBytes:                speedBytes,
		FileID:                    fileID,
		Message:                   message,
		Error:                     errText,
		RemoteDelete:              true,
		DeleteSourceFileSupported: status == driver.OfflineStatusSuccess,
		CreatedAt:                 minCreatedAt,
		UpdatedAt:                 maxUpdatedAt,
	}
}

func normalizeOpenOfflineDisplayPath(raw string) string {
	cleaned := strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	if cleaned == "" || cleaned == "." {
		return "/"
	}
	if !strings.HasPrefix(cleaned, "/") {
		cleaned = "/" + cleaned
	}
	return path.Clean(cleaned)
}

func openOfflinePathDepth(raw string) int {
	trimmed := strings.Trim(normalizeOpenOfflineDisplayPath(raw), "/")
	if trimmed == "" {
		return 0
	}
	return strings.Count(trimmed, "/") + 1
}

func (h *Handler) writeOpenOfflineError(w http.ResponseWriter, err error) {
	writeErr(w, h.sanitizeOpenOfflineError(err))
}

func (h *Handler) openOfflineErrorMessage(err error) string {
	sanitized := h.sanitizeOpenOfflineError(err)
	if ae, ok := domain.AsAppError(sanitized); ok && ae.Message != "" {
		return ae.Message
	}
	return "服务内部错误"
}

func (h *Handler) sanitizeOpenOfflineError(err error) error {
	if err == nil {
		return nil
	}
	ae, ok := domain.AsAppError(err)
	if !ok {
		return domain.Wrap(domain.CodeInternal, err)
	}
	switch ae.Code {
	case domain.CodeDriverError, domain.CodeInternal:
		return domain.Wrap(ae.Code, err)
	case domain.CodeValidation, domain.CodeNotImplement,
		domain.CodeAdminAuthRequired, domain.CodePermissionDenied,
		domain.CodeNotFound, domain.CodeRateLimited, domain.CodeAuthExpired:
		if strings.TrimSpace(ae.Message) == "" || containsHostPath(ae.Message, h.openOfflineHostPaths()) {
			return domain.Wrap(ae.Code, err)
		}
		return &domain.AppError{Code: ae.Code, Message: ae.Message, Err: err}
	default:
		return domain.Wrap(domain.CodeInternal, err)
	}
}

func openOfflineErrorType(err error) string {
	if ae, ok := domain.AsAppError(err); ok {
		return string(ae.Code)
	}
	return string(domain.CodeInternal)
}

func (h *Handler) openOfflineHostPaths(extra ...string) []string {
	candidates := make([]string, 0, 4+len(extra))
	candidates = append(candidates, h.dataDir, h.strmDir, os.TempDir())
	if h.uploads != nil {
		candidates = append(candidates, h.uploads.TempDir())
	}
	candidates = append(candidates, extra...)
	out := make([]string, 0, len(candidates))
	for _, raw := range candidates {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		cleaned := filepath.Clean(trimmed)
		if len(cleaned) <= 1 || cleaned == "." || !strings.ContainsAny(cleaned, `/\`) {
			continue
		}
		out = append(out, cleaned)
	}
	return out
}

func containsHostPath(text string, hostPaths []string) bool {
	if strings.TrimSpace(text) == "" {
		return false
	}
	for _, p := range hostPaths {
		if strings.Contains(text, p) {
			return true
		}
		if slash := filepath.ToSlash(p); slash != p && strings.Contains(text, slash) {
			return true
		}
	}
	scrubbed := openOfflineURLPattern.ReplaceAllString(text, " ")
	if openOfflineWinPathPattern.MatchString(scrubbed) {
		return true
	}
	for _, prefix := range openOfflineUnixPrefixes {
		for offset := 0; offset < len(scrubbed); {
			idx := strings.Index(scrubbed[offset:], prefix)
			if idx < 0 {
				break
			}
			pos := offset + idx
			if pos == 0 || isHostPathBoundary(scrubbed[pos-1]) {
				return true
			}
			offset = pos + len(prefix)
		}
	}
	return false
}

func isHostPathBoundary(b byte) bool {
	switch b {
	case ' ', '\t', '\n', '\r', ':', '(', '[', '"', '\'', '=', ',':
		return true
	default:
		return false
	}
}
