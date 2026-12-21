package guanying

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"

	"github.com/google/uuid"

	"litepan/internal/domain"
	"litepan/internal/httpx"
	"litepan/internal/proxybase"
	"litepan/internal/settings"
)

const (
	maskedToken = "********"

	ModeStorage = "storage"
	ModeGlobal  = "global"

	ScanModeIncremental = "incremental"
	ScanModeFull        = "full"

	FallbackModeSkip = "skip"
	FallbackModeScan = "scan"

	DefaultIncrementalMaxPaths = 200
	refreshBatchSize           = 100

	webhookStoragesPath = "/api/v1/webhooks/storages"
	webhookRefreshPath  = "/api/v1/webhooks/refresh"
	webhookSourceHeader = "X-Webhook-Source"
	webhookSourceValue  = "litepan"

	maxResponseBytes = 2 << 20
)

type Options struct {
	Settings     *settings.Service
	Configs      domain.ConfigRepository
	StrmDir      string
	ListAccounts func(ctx context.Context) ([]*domain.Account, error)
	Log          *slog.Logger
}

type Service struct {
	settings     *settings.Service
	configs      domain.ConfigRepository
	strmDir      string
	listAccounts func(ctx context.Context) ([]*domain.Account, error)
	log          *slog.Logger
	client       *http.Client
}

type Config struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	ServerURL    string `json:"server_url"`
	Token        string `json:"token"`
	HasToken     bool   `json:"has_token"`
	StrmPathMaps string `json:"strm_path_maps"`
}

type storedConfig struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	ServerURL    string `json:"server_url"`
	Token        string `json:"token"`
	StrmPathMaps string `json:"strm_path_maps,omitempty"`
}

type UpdateRequest struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	ServerURL    string `json:"server_url"`
	Token        string `json:"token"`
	StrmPathMaps string `json:"strm_path_maps"`
}

type State struct {
	Items []Config `json:"items"`
}

type TestResult struct {
	OK           bool `json:"ok"`
	StorageCount int  `json:"storage_count"`
}

type Storage struct {
	ID        int64  `json:"id"`
	Name      string `json:"name"`
	Type      string `json:"type"`
	MountPath string `json:"mount_path,omitempty"`
}

type PathChange struct {
	RelPath    string `json:"rel_path"`
	TaskRelDir string `json:"task_rel_dir,omitempty"`
	UpdateType string `json:"update_type"`
	IsDir      bool   `json:"is_dir,omitempty"`
}

type RefreshRequest struct {
	ConfigID     string       `json:"config_id"`
	Mode         string       `json:"mode"`
	StorageID    int64        `json:"storage_id"`
	StorageName  string       `json:"storage_name,omitempty"`
	ScanMode     string       `json:"scan_mode,omitempty"`
	FallbackMode string       `json:"fallback_mode,omitempty"`
	HasUpstream  bool         `json:"has_upstream,omitempty"`
	Changes      []PathChange `json:"changes,omitempty"`
	Paths        []string     `json:"paths,omitempty"`
}

type RefreshResult struct {
	ConfigID       string   `json:"config_id"`
	ConfigName     string   `json:"config_name"`
	Mode           string   `json:"mode"`
	StorageID      int64    `json:"storage_id,omitempty"`
	StorageName    string   `json:"storage_name,omitempty"`
	PathsCount     int      `json:"paths_count,omitempty"`
	SamplePaths    []string `json:"sample_paths,omitempty"`
	Fallback       bool     `json:"fallback,omitempty"`
	FallbackReason string   `json:"fallback_reason,omitempty"`
	SkipReason     string   `json:"skip_reason,omitempty"`
	Message        string   `json:"message,omitempty"`
}

type storagesEnvelope struct {
	Code    int       `json:"code"`
	Message string    `json:"message"`
	Data    []Storage `json:"data"`
}

type webhookRefreshPayload struct {
	StorageID          int64    `json:"storage_id,omitempty"`
	Paths              []string `json:"paths,omitempty"`
	DirectStoragePaths *bool    `json:"direct_storage_paths,omitempty"`
}

type webhookRefreshEnvelope struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    struct {
		Accepted       bool   `json:"accepted"`
		Blocked        bool   `json:"blocked"`
		RefreshedCache bool   `json:"refreshed_cache"`
		ScanQueued     bool   `json:"scan_queued"`
		Message        string `json:"message"`
	} `json:"data"`
}

func New(opts Options) *Service {
	log := opts.Log
	if log == nil {
		log = slog.Default()
	}
	client := httpx.NewClient(httpx.ClientOptions{DisableCompression: true})
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	strmDir := strings.TrimSpace(opts.StrmDir)
	if strmDir == "" {
		strmDir = "strm"
	}
	return &Service{
		settings:     opts.Settings,
		configs:      opts.Configs,
		strmDir:      canonicalLocalDir(strmDir),
		listAccounts: opts.ListAccounts,
		log:          log,
		client:       client,
	}
}

func (s *Service) Snapshots() []Config {
	stored := s.storedConfigsFromSettings()
	items := make([]Config, 0, len(stored))
	for _, cfg := range stored {
		hasToken := cfg.Token != ""
		tok := ""
		if hasToken {
			tok = maskedToken
		}
		items = append(items, Config{
			ID:           cfg.ID,
			Name:         cfg.Name,
			ServerURL:    cfg.ServerURL,
			Token:        tok,
			HasToken:     hasToken,
			StrmPathMaps: cfg.StrmPathMaps,
		})
	}
	return items
}

func (s *Service) State() State {
	return State{Items: s.Snapshots()}
}

func (s *Service) Replace(ctx context.Context, inputs []UpdateRequest) (State, error) {
	if s.settings == nil {
		return State{}, domain.Errf(domain.CodeNotImplement)
	}
	stored := s.storedConfigsFromSettings()
	storedByID := make(map[string]storedConfig, len(stored))
	for _, cfg := range stored {
		storedByID[cfg.ID] = cfg
	}

	out := make([]storedConfig, 0, len(inputs))
	seenIDs := make(map[string]struct{}, len(inputs))
	seenNames := make(map[string]struct{}, len(inputs))
	for _, in := range inputs {
		name := strings.TrimSpace(in.Name)
		if name == "" {
			return State{}, domain.Errorf(domain.CodeValidation, "请输入观影配置名称")
		}
		if len([]rune(name)) > 40 {
			return State{}, domain.Errorf(domain.CodeValidation, "观影配置名称不能超过 40 个字符")
		}
		serverURL, err := normalizeServerURL(in.ServerURL)
		if err != nil {
			return State{}, err
		}
		id := strings.TrimSpace(in.ID)
		if id == "" {
			id = "gy-" + uuid.NewString()
		}
		if _, ok := seenIDs[id]; ok {
			return State{}, domain.Errorf(domain.CodeValidation, "观影配置重复")
		}
		seenIDs[id] = struct{}{}
		nameKey := strings.ToLower(name)
		if _, ok := seenNames[nameKey]; ok {
			return State{}, domain.Errorf(domain.CodeValidation, "观影配置名称不能重复")
		}
		seenNames[nameKey] = struct{}{}

		token := strings.TrimSpace(in.Token)
		if token == "" || token == maskedToken {
			if old, ok := storedByID[id]; ok && old.Token != "" {
				token = old.Token
			} else {
				return State{}, domain.Errorf(domain.CodeValidation, "请填写观影 Webhook 令牌")
			}
		}
		out = append(out, storedConfig{
			ID:           id,
			Name:         name,
			ServerURL:    serverURL,
			Token:        token,
			StrmPathMaps: normalizeStrmPathMaps(in.StrmPathMaps),
		})
	}

	raw, err := json.Marshal(out)
	if err != nil {
		return State{}, domain.Wrap(domain.CodeInternal, err)
	}
	if err := s.settings.Update(ctx, map[string]string{
		settings.KeyGuanyingInstances: string(raw),
	}); err != nil {
		return State{}, err
	}
	return s.State(), nil
}

func (s *Service) Test(ctx context.Context) (TestResult, error) {
	cfg, err := s.resolveConfig("")
	if err != nil {
		return TestResult{}, err
	}
	return s.testConfig(ctx, cfg)
}

func (s *Service) TestUpdate(ctx context.Context, in UpdateRequest) (TestResult, error) {
	id := strings.TrimSpace(in.ID)
	old, hasOld := s.findStoredConfig(id)

	rawURL := strings.TrimSpace(in.ServerURL)
	if rawURL == "" && hasOld {
		rawURL = old.ServerURL
	}
	serverURL, err := normalizeServerURL(rawURL)
	if err != nil {
		return TestResult{}, err
	}

	token := strings.TrimSpace(in.Token)
	if token == "" || token == maskedToken {
		if hasOld && old.Token != "" {
			token = old.Token
		} else {
			return TestResult{}, domain.Errorf(domain.CodeValidation, "请填写观影 Webhook 令牌")
		}
	}

	cfg := storedConfig{
		ID:           id,
		Name:         strings.TrimSpace(in.Name),
		ServerURL:    serverURL,
		Token:        token,
		StrmPathMaps: normalizeStrmPathMaps(in.StrmPathMaps),
	}
	return s.testConfig(ctx, cfg)
}

func (s *Service) testConfig(ctx context.Context, cfg storedConfig) (TestResult, error) {
	testCtx, cancel := context.WithTimeout(ctx, proxybase.TestRequestTimeout)
	defer cancel()
	storages, err := s.listStorages(testCtx, cfg)
	if err != nil {
		return TestResult{}, err
	}
	return TestResult{OK: true, StorageCount: len(storages)}, nil
}

func (s *Service) ListStorages(ctx context.Context, configIDs ...string) ([]Storage, error) {
	configID := ""
	if len(configIDs) > 0 {
		configID = configIDs[0]
	}
	cfg, err := s.resolveConfig(configID)
	if err != nil {
		return nil, err
	}
	return s.listStorages(ctx, cfg)
}

func (s *Service) listStorages(ctx context.Context, cfg storedConfig) ([]Storage, error) {
	if strings.TrimSpace(cfg.ServerURL) == "" {
		return nil, domain.Errorf(domain.CodeValidation, "请填写观影服务地址")
	}
	if strings.TrimSpace(cfg.Token) == "" {
		return nil, domain.Errorf(domain.CodeValidation, "请填写观影 Webhook 令牌")
	}
	endpoint := strings.TrimRight(cfg.ServerURL, "/") + webhookStoragesPath
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, domain.Errorf(domain.CodeValidation, "观影服务地址无效")
	}
	req.Header.Set("Authorization", "Bearer "+cfg.Token)
	req.Header.Set("Accept", "application/json")

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, guanyingConnectError(err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return nil, domain.Errorf(domain.CodeDriverError, "读取观影响应失败")
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return nil, domain.Errorf(domain.CodeDriverError, "观影服务返回重定向 HTTP %d，请检查地址协议或反代配置", resp.StatusCode)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 400 {
		return nil, guanyingHTTPError(resp.StatusCode, body)
	}

	var env storagesEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, domain.Errorf(domain.CodeDriverError, "观影服务端返回了非 JSON 响应，请检查服务地址是否正确")
	}
	if env.Code != 0 {
		msg := strings.TrimSpace(env.Message)
		if msg == "" {
			msg = fmt.Sprintf("观影接口返回错误（code=%d）", env.Code)
		}
		return nil, domain.Errorf(domain.CodeDriverError, "%s", msg)
	}
	if env.Data == nil {
		return []Storage{}, nil
	}
	return env.Data, nil
}

func (s *Service) Refresh(ctx context.Context, req RefreshRequest) (RefreshResult, error) {
	cfg, err := s.resolveConfig(req.ConfigID)
	if err != nil {
		return RefreshResult{}, err
	}
	if strings.TrimSpace(cfg.ServerURL) == "" {
		return RefreshResult{}, domain.Errorf(domain.CodeValidation, "请填写观影服务地址")
	}
	if strings.TrimSpace(cfg.Token) == "" {
		return RefreshResult{}, domain.Errorf(domain.CodeValidation, "请填写观影 Webhook 令牌")
	}

	mode := strings.TrimSpace(req.Mode)
	if mode == "" {
		if req.StorageID > 0 {
			mode = ModeStorage
		} else {
			mode = ModeGlobal
		}
	}
	if mode != ModeStorage && mode != ModeGlobal {
		return RefreshResult{}, domain.Errorf(domain.CodeValidation, "观影执行范围无效")
	}
	if mode == ModeStorage && req.StorageID <= 0 {
		return RefreshResult{}, domain.Errorf(domain.CodeValidation, "请选择观影目标存储源")
	}

	if len(req.Paths) > 0 {
		result, err := s.refreshExplicitPaths(ctx, cfg, mode, req.StorageID, strings.TrimSpace(req.StorageName), req.Paths)
		return withRefreshConfig(result, cfg), err
	}

	scanMode := strings.TrimSpace(req.ScanMode)
	switch scanMode {
	case ScanModeIncremental:
		result, err := s.refreshIncremental(ctx, cfg, mode, req)
		return withRefreshConfig(result, cfg), err
	case "", ScanModeFull:
		result, err := s.refreshFull(ctx, cfg, mode, req.StorageID, strings.TrimSpace(req.StorageName), true)
		return withRefreshConfig(result, cfg), err
	default:
		return RefreshResult{}, domain.Errorf(domain.CodeValidation, "观影扫描方式无效")
	}
}

func (s *Service) refreshExplicitPaths(ctx context.Context, cfg storedConfig, mode string, storageID int64, storageName string, rawPaths []string) (RefreshResult, error) {
	paths := normalizeManualPaths(rawPaths)
	if len(paths) == 0 {
		return RefreshResult{}, domain.Errorf(domain.CodeValidation, "请提供有效的刷新路径")
	}
	targetStorageID := int64(0)
	if mode == ModeStorage {
		targetStorageID = storageID
	}
	var directStoragePaths *bool
	if targetStorageID > 0 {
		directStoragePaths = boolPtr(true)
	}
	msg, err := s.postRefreshBatched(ctx, cfg, targetStorageID, paths, directStoragePaths)
	if err != nil {
		return RefreshResult{}, err
	}
	sampleLimit := min(5, len(paths))
	return RefreshResult{
		Mode:        "path",
		StorageID:   targetStorageID,
		StorageName: storageName,
		PathsCount:  len(paths),
		SamplePaths: append([]string(nil), paths[:sampleLimit]...),
		Message:     msg,
	}, nil
}

func (s *Service) refreshFull(ctx context.Context, cfg storedConfig, mode string, storageID int64, storageName string, verifyStorage bool) (RefreshResult, error) {
	targetStorageID := int64(0)
	if mode == ModeStorage {
		if storageID <= 0 {
			return RefreshResult{}, domain.Errorf(domain.CodeValidation, "请选择观影目标存储源")
		}
		if verifyStorage {
			selected, err := s.findStorageByID(ctx, cfg, storageID)
			if err != nil {
				return RefreshResult{}, err
			}
			storageName = selected.Name
		}
		targetStorageID = storageID
	}
	msg, err := s.postRefreshOnce(ctx, cfg, targetStorageID, nil, nil)
	if err != nil {
		return RefreshResult{}, err
	}
	return RefreshResult{
		Mode:        mode,
		StorageID:   targetStorageID,
		StorageName: storageName,
		Message:     msg,
	}, nil
}

func (s *Service) findStorageByID(ctx context.Context, cfg storedConfig, storageID int64) (*Storage, error) {
	storages, err := s.listStorages(ctx, cfg)
	if err != nil {
		return nil, err
	}
	for i := range storages {
		if storages[i].ID == storageID {
			return &storages[i], nil
		}
	}
	return nil, domain.Errorf(domain.CodeValidation, "所选观影存储源不存在")
}

func (s *Service) postRefreshBatched(ctx context.Context, cfg storedConfig, storageID int64, paths []string, directStoragePaths *bool) (string, error) {
	var lastMsg string
	for start := 0; start < len(paths); start += refreshBatchSize {
		end := min(start+refreshBatchSize, len(paths))
		msg, err := s.postRefreshOnce(ctx, cfg, storageID, paths[start:end], directStoragePaths)
		if err != nil {
			return "", err
		}
		if msg != "" {
			lastMsg = msg
		}
	}
	return lastMsg, nil
}

func (s *Service) postRefreshOnce(ctx context.Context, cfg storedConfig, storageID int64, paths []string, directStoragePaths *bool) (string, error) {
	payload := webhookRefreshPayload{
		StorageID:          storageID,
		Paths:              paths,
		DirectStoragePaths: directStoragePaths,
	}
	reqBody, err := json.Marshal(payload)
	if err != nil {
		return "", domain.Wrap(domain.CodeInternal, err)
	}
	endpoint := strings.TrimRight(cfg.ServerURL, "/") + webhookRefreshPath
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(reqBody))
	if err != nil {
		return "", domain.Errorf(domain.CodeValidation, "观影服务地址无效")
	}
	req.Header.Set("Authorization", "Bearer "+cfg.Token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set(webhookSourceHeader, webhookSourceValue)

	resp, err := s.client.Do(req)
	if err != nil {
		return "", guanyingConnectError(err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return "", domain.Errorf(domain.CodeDriverError, "读取观影响应失败")
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return "", domain.Errorf(domain.CodeDriverError, "观影服务返回重定向 HTTP %d，请检查地址协议或反代配置", resp.StatusCode)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 400 {
		return "", guanyingHTTPError(resp.StatusCode, body)
	}

	var env webhookRefreshEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		return "", domain.Errorf(domain.CodeDriverError, "观影服务端返回了非 JSON 响应，请检查服务地址是否正确")
	}
	if env.Code != 0 {
		msg := strings.TrimSpace(env.Message)
		if msg == "" {
			msg = fmt.Sprintf("观影接口返回错误（code=%d）", env.Code)
		}
		return "", domain.Errorf(domain.CodeDriverError, "%s", msg)
	}
	if env.Data.Blocked {
		msg := strings.TrimSpace(env.Data.Message)
		if msg == "" {
			msg = "已拦截全量扫描"
		}
		if len(payload.Paths) > 0 {
			return "", domain.Errorf(domain.CodeDriverError, "观影已拦截根目录扫描请求：%s（请将影片放入子目录，或在观影 Webhook 设置中关闭全量扫描安全保护）", msg)
		}
		return "", domain.Errorf(domain.CodeDriverError, "观影已拦截全量扫描请求：%s（可在观影 Webhook 设置中关闭全量扫描安全保护，或改用增量扫描）", msg)
	}
	if !env.Data.Accepted {
		msg := strings.TrimSpace(env.Data.Message)
		if msg == "" {
			msg = "请检查存储源或路径配置"
		}
		return "", domain.Errorf(domain.CodeDriverError, "观影未匹配到目标存储源：%s", msg)
	}
	return strings.TrimSpace(env.Data.Message), nil
}

func boolPtr(v bool) *bool {
	return &v
}

func withRefreshConfig(result RefreshResult, cfg storedConfig) RefreshResult {
	result.ConfigID = cfg.ID
	result.ConfigName = cfg.Name
	return result
}

func (s *Service) storedConfigsFromSettings() []storedConfig {
	if s.settings == nil {
		return nil
	}
	raw := strings.TrimSpace(s.settings.String(settings.KeyGuanyingInstances))
	if raw == "" {
		return nil
	}
	var configs []storedConfig
	if err := json.Unmarshal([]byte(raw), &configs); err != nil {
		s.log.Error("观影联动配置解析失败", "error", err)
		return nil
	}
	for i := range configs {
		configs[i].ID = strings.TrimSpace(configs[i].ID)
		configs[i].Name = strings.TrimSpace(configs[i].Name)
		configs[i].ServerURL = strings.TrimRight(strings.TrimSpace(configs[i].ServerURL), "/")
		configs[i].Token = strings.TrimSpace(configs[i].Token)
		configs[i].StrmPathMaps = normalizeStrmPathMaps(configs[i].StrmPathMaps)
	}
	return configs
}

func (s *Service) findStoredConfig(id string) (storedConfig, bool) {
	id = strings.TrimSpace(id)
	if id == "" {
		return storedConfig{}, false
	}
	for _, cfg := range s.storedConfigsFromSettings() {
		if cfg.ID == id {
			return cfg, true
		}
	}
	return storedConfig{}, false
}

func (s *Service) resolveConfig(id string) (storedConfig, error) {
	id = strings.TrimSpace(id)
	configs := s.storedConfigsFromSettings()
	if id != "" {
		for _, cfg := range configs {
			if cfg.ID == id {
				return cfg, nil
			}
		}
		return storedConfig{}, domain.Errorf(domain.CodeValidation, "所选观影配置不存在")
	}
	if len(configs) > 0 {
		return configs[0], nil
	}
	return storedConfig{}, domain.Errorf(domain.CodeValidation, "请先配置观影联动")
}

func normalizeServerURL(raw string) (string, error) {
	v := strings.TrimRight(strings.TrimSpace(raw), "/")
	if v == "" {
		return "", domain.Errorf(domain.CodeValidation, "请填写观影服务地址")
	}
	u, err := url.Parse(v)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", domain.Errorf(domain.CodeValidation, "观影服务地址格式不正确，请以 http:// 或 https:// 开头")
	}
	return v, nil
}

func guanyingHTTPError(status int, body []byte) *domain.AppError {
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden:
		return domain.Errorf(domain.CodeDriverError, "观影 Webhook 令牌无效或已过期")
	case http.StatusNotFound:
		return domain.Errorf(domain.CodeDriverError, "观影服务端未支持原生联动接口，请将观影服务端升级至最新版本")
	default:
		var env struct {
			Message string `json:"message"`
			Error   string `json:"error"`
		}
		if len(body) > 0 && json.Unmarshal(body, &env) == nil {
			msg := strings.TrimSpace(env.Message)
			if msg == "" {
				msg = strings.TrimSpace(env.Error)
			}
			if msg != "" {
				return domain.Errorf(domain.CodeDriverError, "观影服务返回错误（HTTP %d）：%s", status, msg)
			}
		}
		if status >= 500 {
			return domain.Errorf(domain.CodeDriverError, "观影服务异常（HTTP %d），请稍后重试", status)
		}
		return domain.Errorf(domain.CodeDriverError, "观影服务请求失败（HTTP %d）", status)
	}
}

func guanyingConnectError(err error) *domain.AppError {
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return domain.Errorf(domain.CodeDriverError, "观影服务连接超时，请检查网络与服务是否在线")
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "connection refused"):
		return domain.Errorf(domain.CodeDriverError, "观影服务无法连接，请检查地址和端口是否正确")
	case strings.Contains(msg, "no such host"), strings.Contains(msg, "cannot resolve"), strings.Contains(msg, "lookup"):
		return domain.Errorf(domain.CodeDriverError, "观影服务地址无法解析，请检查主机名或 IP")
	case strings.Contains(msg, "context deadline exceeded"), strings.Contains(msg, "timeout"):
		return domain.Errorf(domain.CodeDriverError, "观影服务连接超时，请检查网络与服务是否在线")
	default:
		return domain.Errorf(domain.CodeDriverError, "观影服务无法连接，请检查地址是否正确")
	}
}
