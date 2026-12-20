package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	_ "litepan/drivers/LocalFs"
	"litepan/internal/account"
	"litepan/internal/apikey"
	"litepan/internal/automation"
	"litepan/internal/cache"
	"litepan/internal/core/driverexec"
	"litepan/internal/domain"
	"litepan/internal/driver"
	"litepan/internal/file"
	"litepan/internal/offlinedownload"
	"litepan/internal/store"
	"litepan/internal/upload"
)

type openOfflineDeleteCall struct {
	ref              driver.OfflineTaskRef
	deleteSourceFile bool
}

type mockOpenOfflineDriver struct {
	mu              sync.Mutex
	caps            driver.OfflineDownloadCapabilities
	addURLsErr      error
	addResults      []driver.OfflineAddResult
	refreshErr      error
	refreshUpdates  []driver.OfflineTaskUpdate
	refreshCalls    int
	deleteErr       error
	deleteCalls     []openOfflineDeleteCall
	prepareRes      *driver.OfflineTorrentPreparation
	prepareErr      error
	addTorrentRes   *driver.OfflineAddResult
	addTorrentErr   error
	createdFolders  []string
	createFolderErr error
	uploadedCount   int
	deletedFileIDs  []string
}

func (*mockOpenOfflineDriver) Config() driver.Config      { return driver.Config{Name: "mock-offline"} }
func (*mockOpenOfflineDriver) GetAddition() any           { return &struct{}{} }
func (*mockOpenOfflineDriver) Init(context.Context) error { return nil }
func (*mockOpenOfflineDriver) Drop(context.Context) error { return nil }
func (*mockOpenOfflineDriver) Ping(context.Context) error { return nil }
func (*mockOpenOfflineDriver) ListFiles(context.Context, string) ([]domain.FileItem, error) {
	return []domain.FileItem{{ID: "dir-root-1", Name: "电影", IsDir: true}}, nil
}
func (*mockOpenOfflineDriver) GetFileInfo(_ context.Context, fileID string) (*domain.FileItem, error) {
	return &domain.FileItem{ID: fileID, Name: "电影", IsDir: true}, nil
}
func (d *mockOpenOfflineDriver) CreateFolder(_ context.Context, parentID, name string) (*domain.FileItem, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.createFolderErr != nil {
		return nil, d.createFolderErr
	}
	d.createdFolders = append(d.createdFolders, parentID+"/"+name)
	return &domain.FileItem{ID: "folder-" + strconv.Itoa(len(d.createdFolders)), Name: name, IsDir: true}, nil
}
func (d *mockOpenOfflineDriver) OfflineDownloadCapabilities() driver.OfflineDownloadCapabilities {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.caps
}
func (d *mockOpenOfflineDriver) AddOfflineURLs(_ context.Context, req driver.OfflineURLRequest) ([]driver.OfflineAddResult, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.addURLsErr != nil {
		return nil, d.addURLsErr
	}
	if len(d.addResults) > 0 {
		return append([]driver.OfflineAddResult(nil), d.addResults...), nil
	}
	out := make([]driver.OfflineAddResult, 0, len(req.URLs))
	for i, u := range req.URLs {
		out = append(out, driver.OfflineAddResult{
			Source:         u,
			ProviderTaskID: fmt.Sprintf("prov-%d", i+1),
			InfoHash:       fmt.Sprintf("hash-%d", i+1),
			Name:           fmt.Sprintf("video-%d.mkv", i+1),
			Success:        true,
		})
	}
	return out, nil
}
func (d *mockOpenOfflineDriver) RefreshOfflineTasks(_ context.Context, _ []driver.OfflineTaskRef) ([]driver.OfflineTaskUpdate, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.refreshCalls++
	if d.refreshErr != nil {
		return nil, d.refreshErr
	}
	return append([]driver.OfflineTaskUpdate(nil), d.refreshUpdates...), nil
}
func (d *mockOpenOfflineDriver) DeleteOfflineTask(_ context.Context, ref driver.OfflineTaskRef, deleteSourceFile bool) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.deleteErr != nil {
		return d.deleteErr
	}
	d.deleteCalls = append(d.deleteCalls, openOfflineDeleteCall{ref: ref, deleteSourceFile: deleteSourceFile})
	return nil
}
func (d *mockOpenOfflineDriver) PrepareOfflineTorrent(_ context.Context, _ string, fileName string) (*driver.OfflineTorrentPreparation, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.prepareErr != nil {
		return nil, d.prepareErr
	}
	if d.prepareRes != nil {
		copy := *d.prepareRes
		return &copy, nil
	}
	return &driver.OfflineTorrentPreparation{
		TorrentName: strings.TrimSuffix(fileName, ".torrent"),
		TotalSize:   2048,
		InfoHash:    "bt-hash-001",
		Files: []driver.OfflineTorrentFile{
			{Index: 0, Path: "Movie.mkv", Size: 1536, Wanted: true},
			{Index: 1, Path: "Movie.srt", Size: 512, Wanted: true},
		},
	}, nil
}
func (d *mockOpenOfflineDriver) AddOfflineTorrent(_ context.Context, req driver.OfflineTorrentRequest) (*driver.OfflineAddResult, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.addTorrentErr != nil {
		return nil, d.addTorrentErr
	}
	if d.addTorrentRes != nil {
		copy := *d.addTorrentRes
		return &copy, nil
	}
	return &driver.OfflineAddResult{
		Source:         req.Preparation.TorrentName,
		ProviderTaskID: "bt-prov-1",
		InfoHash:       req.Preparation.InfoHash,
		Name:           req.Preparation.TorrentName,
		Success:        true,
	}, nil
}

func (d *mockOpenOfflineDriver) UploadLocalFile(_ context.Context, req driver.LocalUploadRequest) (*driver.LocalUploadResult, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.uploadedCount++
	return &driver.LocalUploadResult{
		FileID:   fmt.Sprintf("uploaded-file-%d", d.uploadedCount),
		FileName: req.FileName,
	}, nil
}

func (d *mockOpenOfflineDriver) DeleteFiles(_ context.Context, fileIDs []string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.deletedFileIDs = append(d.deletedFileIDs, fileIDs...)
	return nil
}

type mockDriverProvider struct {
	mu      sync.Mutex
	drivers map[int64]driver.Driver
	errs    map[int64]error
}

func (p *mockDriverProvider) Get(_ context.Context, accountID int64) (driver.Driver, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err, ok := p.errs[accountID]; ok {
		return nil, err
	}
	if drv, ok := p.drivers[accountID]; ok {
		return drv, nil
	}
	return nil, domain.Errf(domain.CodeNotFound)
}

type openOfflineTestEnv struct {
	t           *testing.T
	ctx         context.Context
	repos       *store.Store
	router      http.Handler
	dataDir     string
	provider    *mockDriverProvider
	uploadMgr   *upload.Manager
	offlineSvc  *offlinedownload.Service
	drv1        *mockOpenOfflineDriver
	drv2        *mockOpenOfflineDriver
	drvDisabled *mockOpenOfflineDriver
	acc1        *domain.Account
	acc2        *domain.Account
	accBroken   *domain.Account
	accDisabled *domain.Account
	offlineKey  apikey.KeyView
	readonlyKey apikey.KeyView
	taskKey     apikey.KeyView
	disabledKey apikey.KeyView
	expiredKey  apikey.KeyView
}

func newOpenOfflineTestEnv(t *testing.T) *openOfflineTestEnv {
	t.Helper()
	ctx := context.Background()
	db, err := store.Open(ctx, store.Options{Memory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	repos := store.New(db)
	dataDir := t.TempDir()

	createAcc := func(name, drvType string, active bool) *domain.Account {
		a := &domain.Account{Name: name, DriverType: drvType, IsActive: active, Config: `{}`}
		a.ID, err = repos.Accounts.Create(ctx, a)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	acc1 := createAcc("115 主号", "115_open", true)
	acc2 := createAcc("光鸭副号", "guangya", true)
	accBroken := createAcc("授权失效号", "115_open", true)
	accDisabled := createAcc("已停用号", "115_open", false)

	drv1 := &mockOpenOfflineDriver{
		caps: driver.OfflineDownloadCapabilities{
			SupportsURLs:      true,
			SupportsBatchURLs: true,
			SupportsTorrent:   true,
			URLSchemes:        []string{"http", "https", "magnet", "ed2k"},
			RootTargetAllowed: true,
			RemoteDelete:      true,
		},
	}
	drv2 := &mockOpenOfflineDriver{
		caps: driver.OfflineDownloadCapabilities{
			SupportsURLs:      true,
			SupportsBatchURLs: true,
			SupportsTorrent:   false,
			URLSchemes:        []string{"http", "https"},
			RootTargetAllowed: false,
			RemoteDelete:      true,
		},
	}
	drvDisabled := &mockOpenOfflineDriver{
		caps: driver.OfflineDownloadCapabilities{
			SupportsURLs: true,
			URLSchemes:   []string{"https"},
			RemoteDelete: true,
		},
	}
	provider := &mockDriverProvider{
		drivers: map[int64]driver.Driver{
			acc1.ID:        drv1,
			acc2.ID:        drv2,
			accDisabled.ID: drvDisabled,
		},
		errs: map[int64]error{
			accBroken.ID: domain.Errorf(domain.CodeAuthExpired, "上游 token 已失效: %s/secret", dataDir),
		},
	}

	exec := driverexec.New(provider, nil)
	dirCache := cache.NewService(cache.Options{MaxItems: 32})
	t.Cleanup(dirCache.Close)
	fileSvc := file.NewService(exec, dirCache, repos.Accounts, nil, nil, nil)
	uploadMgr := upload.NewManager(upload.Options{Exec: exec, Repo: repos.UploadTasks, DataDir: dataDir})
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = uploadMgr.Stop(stopCtx)
	})
	offlineSvc := offlinedownload.New(offlinedownload.Options{
		Exec:     exec,
		Accounts: repos.Accounts,
		Repo:     repos.OfflineDownloads,
		Folders:  fileSvc,
		DataDir:  dataDir,
	})
	offlineSvc.SetUploads(uploadMgr)

	keys := apikey.New(apikey.Options{Repo: repos.ApiKeys})
	createKey := func(name, typ, status string) apikey.KeyView {
		k, err := keys.Create(ctx, apikey.CreateInput{Name: name, KeyType: typ, Status: status})
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	offlineKey := createKey("云下载", domain.ApiKeyTypeOffline, domain.ApiKeyStatusActive)
	readonlyKey := createKey("只读", domain.ApiKeyTypeReadonly, domain.ApiKeyStatusActive)
	taskKey := createKey("任务", domain.ApiKeyTypeTask, domain.ApiKeyStatusActive)
	disabledKey := createKey("禁用", domain.ApiKeyTypeOffline, domain.ApiKeyStatusDisabled)
	expiredKey := createKey("过期", domain.ApiKeyTypeOffline, domain.ApiKeyStatusActive)
	old, err := repos.ApiKeys.Get(ctx, expiredKey.ID)
	if err != nil {
		t.Fatal(err)
	}
	old.ExpiresAt = time.Now().UTC().Add(-time.Hour)
	if err := repos.ApiKeys.Update(ctx, old); err != nil {
		t.Fatal(err)
	}

	router := NewRouter(Deps{
		AccountSvc:       account.NewService(account.Options{Accounts: repos.Accounts, AuthStates: repos.AuthStates}),
		Files:            fileSvc,
		ApiKeys:          keys,
		Automation:       automation.New(automation.Options{Rules: repos.AutomationRules, ApiKeys: keys}),
		Uploads:          uploadMgr,
		OfflineDownloads: offlineSvc,
		DataDir:          dataDir,
	})

	return &openOfflineTestEnv{
		t:           t,
		ctx:         ctx,
		repos:       repos,
		router:      router,
		dataDir:     dataDir,
		provider:    provider,
		uploadMgr:   uploadMgr,
		offlineSvc:  offlineSvc,
		drv1:        drv1,
		drv2:        drv2,
		drvDisabled: drvDisabled,
		acc1:        acc1,
		acc2:        acc2,
		accBroken:   accBroken,
		accDisabled: accDisabled,
		offlineKey:  offlineKey,
		readonlyKey: readonlyKey,
		taskKey:     taskKey,
		disabledKey: disabledKey,
		expiredKey:  expiredKey,
	}
}

func (e *openOfflineTestEnv) call(method, endpoint, header, value, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, endpoint, strings.NewReader(body))
	if header != "" {
		req.Header.Set(header, value)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	e.router.ServeHTTP(rec, req)
	return rec
}

func (e *openOfflineTestEnv) callBearer(method, endpoint, key, body string) *httptest.ResponseRecorder {
	return e.call(method, endpoint, "Authorization", "Bearer "+key, body)
}

func (e *openOfflineTestEnv) uploadTorrent(endpoint, key string, accountID int64, fileName string, content []byte) *httptest.ResponseRecorder {
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	if err := mw.WriteField("account_id", strconv.FormatInt(accountID, 10)); err != nil {
		e.t.Fatal(err)
	}
	fw, err := mw.CreateFormFile("file", fileName)
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := fw.Write(content); err != nil {
		e.t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		e.t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, endpoint, &buf)
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	rec := httptest.NewRecorder()
	e.router.ServeHTTP(rec, req)
	return rec
}

func TestOpenOfflineAuthMatrix(t *testing.T) {
	env := newOpenOfflineTestEnv(t)

	const (
		openAccounts      = "/api/open/accounts"
		openFilesList     = "/api/open/files/list?account_id="
		openFilesInfo     = "/api/open/files/info?account_id="
		openWebhook       = "/api/open/automation/events"
		offlineAccounts   = "/api/open/offline-download/accounts"
		offlineTasks      = "/api/open/offline-download/tasks"
		offlineCapability = "/api/open/offline-download/capabilities?account_id="
	)

	t.Run("offline Key 可读账号/目录并访问云下载，但无法调自动化 Webhook", func(t *testing.T) {
		res := env.callBearer(http.MethodGet, openAccounts, env.offlineKey.Key, "")
		if res.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("缺少 Cache-Control: no-store: %v", res.Header())
		}
		var accounts []map[string]any
		decodeOpenData(t, res, &accounts)
		if len(accounts) != 3 {
			t.Fatalf("期望 3 个启用账号，实际: %#v", accounts)
		}
		for _, a := range accounts {
			if len(a) != 3 {
				t.Fatalf("/api/open/accounts 必须保持 3 字段不变: %#v", a)
			}
		}

		if res := env.callBearer(http.MethodGet, openFilesList+strconv.FormatInt(env.acc1.ID, 10), env.offlineKey.Key, ""); res.Code != http.StatusOK {
			t.Fatalf("offline key 应能浏览目录: %d %s", res.Code, res.Body.String())
		}
		if res := env.callBearer(http.MethodGet, openFilesInfo+strconv.FormatInt(env.acc1.ID, 10)+"&file_id=dir-root-1", env.offlineKey.Key, ""); res.Code != http.StatusOK {
			t.Fatalf("offline key 应能读取文件详情: %d %s", res.Code, res.Body.String())
		}
		if res := env.callBearer(http.MethodPost, openWebhook, env.offlineKey.Key, `{"event":"testing"}`); res.Code != http.StatusForbidden {
			t.Fatalf("offline key 调自动化 Webhook 应返回 403，实际: %d %s", res.Code, res.Body.String())
		}
	})

	t.Run("鉴权拒绝矩阵与安全响应头", func(t *testing.T) {
		cases := []struct {
			name       string
			endpoint   string
			header     string
			value      string
			wantStatus int
			wantAuth   bool
		}{
			{"缺少密钥", offlineAccounts, "", "", 401, true},
			{"未知密钥", offlineTasks, "X-API-Key", apikey.PrefixAPI + "unknown", 401, true},
			{"Query 传参无效", offlineAccounts + "?key=" + env.offlineKey.Key, "", "", 401, true},
			{"STRM Key", offlineTasks, "Authorization", "Bearer " + apikey.PrefixStrm + "abc", 401, true},
			{"readonly Key 拒绝访问云下载", offlineAccounts, "Authorization", "Bearer " + env.readonlyKey.Key, 403, false},
			{"task Key 拒绝访问云下载", offlineCapability + strconv.FormatInt(env.acc1.ID, 10), "Authorization", "Bearer " + env.taskKey.Key, 403, false},
			{"禁用 offline Key", offlineTasks, "X-API-Key", env.disabledKey.Key, 403, false},
			{"过期 offline Key", offlineAccounts, "Authorization", "Bearer " + env.expiredKey.Key, 403, false},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				res := env.call(http.MethodGet, tc.endpoint, tc.header, tc.value, "")
				if res.Code != tc.wantStatus {
					t.Fatalf("状态码不符: got=%d want=%d body=%s", res.Code, tc.wantStatus, res.Body.String())
				}
				if res.Header().Get("Cache-Control") != "no-store" {
					t.Fatalf("缺少 Cache-Control: no-store")
				}
				if tc.wantAuth && res.Header().Get("WWW-Authenticate") != "Bearer" {
					t.Fatalf("401 响应缺少 WWW-Authenticate: Bearer")
				}
			})
		}
	})
}

func TestOpenOfflineAccountsCapabilitiesAndFolder(t *testing.T) {
	env := newOpenOfflineTestEnv(t)

	t.Run("聚合账号能力且单账号异常不拖垮列表", func(t *testing.T) {
		res := env.callBearer(http.MethodGet, "/api/open/offline-download/accounts", env.offlineKey.Key, "")
		if strings.Contains(res.Body.String(), env.dataDir) {
			t.Fatalf("响应泄露了宿主机路径: %s", res.Body.String())
		}
		var accounts []openOfflineAccountDTO
		decodeOpenData(t, res, &accounts)
		if len(accounts) != 3 {
			t.Fatalf("应仅返回 3 个启用账号，实际: %+v", accounts)
		}
		byID := make(map[int64]openOfflineAccountDTO, len(accounts))
		for _, item := range accounts {
			byID[item.ID] = item
		}
		if a1 := byID[env.acc1.ID]; !a1.Available || a1.Capabilities == nil || !a1.Capabilities.SupportsTorrent || !a1.Capabilities.RemoteDelete {
			t.Fatalf("账号 1 能力异常: %+v", a1)
		}
		if aBroken := byID[env.accBroken.ID]; aBroken.Available || aBroken.Capabilities != nil || aBroken.ErrorType != string(domain.CodeAuthExpired) {
			t.Fatalf("异常账号应容错标记 available=false: %+v", aBroken)
		}
		if _, exists := byID[env.accDisabled.ID]; exists {
			t.Fatalf("停用账号不应出现在聚合列表中")
		}
	})

	t.Run("单账号能力查询与新建目录", func(t *testing.T) {
		res := env.callBearer(http.MethodGet, fmt.Sprintf("/api/open/offline-download/capabilities?account_id=%d", env.acc1.ID), env.offlineKey.Key, "")
		var cap offlinedownload.Capabilities
		decodeOpenData(t, res, &cap)
		if !cap.SupportsURLs || !cap.SupportsBatchURLs || !cap.SupportsTorrent || !cap.BuiltinEnabled {
			t.Fatalf("单账号能力异常: %+v", cap)
		}

		createRes := env.callBearer(http.MethodPost, "/api/open/offline-download/folders", env.offlineKey.Key,
			fmt.Sprintf(`{"account_id":%d,"parent_id":"root","name":"云下载目录"}`, env.acc1.ID))
		var folder openOfflineFolderDTO
		decodeOpenData(t, createRes, &folder)
		if folder.FolderID != "folder-1" || folder.FolderName != "云下载目录" || folder.ParentID != "root" {
			t.Fatalf("新建目录响应异常: %+v", folder)
		}

		disabledRes := env.callBearer(http.MethodPost, "/api/open/offline-download/folders", env.offlineKey.Key,
			fmt.Sprintf(`{"account_id":%d,"parent_id":"root","name":"拦截"}`, env.accDisabled.ID))
		if disabledRes.Code != http.StatusForbidden {
			t.Fatalf("停用账号建目录应返回 403: %d %s", disabledRes.Code, disabledRes.Body.String())
		}
	})
}

func TestOpenOfflineTasksSanitizationFilteringAndRefreshThrottle(t *testing.T) {
	env := newOpenOfflineTestEnv(t)

	// 1. 提交 2 条正常原生任务到 acc1
	addBody := fmt.Sprintf(`{"account_id":%d,"provider_kind":"native","urls":["https://example.com/a.mkv","https://example.com/b.mkv"],"target_parent_id":"dir-1","target_display_path":"/云下载"}`, env.acc1.ID)
	addRes := env.callBearer(http.MethodPost, "/api/open/offline-download/urls", env.offlineKey.Key, addBody)
	var added []openOfflineTaskDTO
	decodeOpenData(t, addRes, &added)
	if len(added) != 2 {
		t.Fatalf("应返回 2 条任务: %+v", added)
	}

	// 2. 注入一条带宿主机 LocalTempPath 与宿主机路径报错的任务（通过持久层+重启服务模拟内置失败任务），
	// 以及一条归属于停用账号的任务
	hostTemp := filepath.Join(env.dataDir, "builtin_offline", "secret-task-1", "movie.mkv")
	if err := env.repos.OfflineDownloads.Upsert(env.ctx, &domain.OfflineDownloadTaskRecord{
		TaskID:            "builtin-sanitized",
		AccountID:         env.acc1.ID,
		AccountName:       env.acc1.Name,
		DriverType:        env.acc1.DriverType,
		ProviderKind:      offlinedownload.ProviderBuiltin,
		ExecutorType:      offlinedownload.ExecutorURLHTTP,
		SourceKind:        offlinedownload.SourceURL,
		Source:            "https://example.com/secret.mkv",
		Name:              "secret.mkv",
		TargetParentID:    "dir-1",
		TargetDisplayPath: "/云下载",
		Status:            driver.OfflineStatusFailed,
		LocalTempPath:     hostTemp,
		Message:           "open " + hostTemp + ": permission denied",
		Error:             "write " + hostTemp + ": no space left on device",
		CreatedAt:         float64(time.Now().Unix()) - 10,
		UpdatedAt:         float64(time.Now().Unix()) - 10,
	}); err != nil {
		t.Fatal(err)
	}
	if err := env.repos.OfflineDownloads.Upsert(env.ctx, &domain.OfflineDownloadTaskRecord{
		TaskID:            "disabled-acc-task",
		AccountID:         env.accDisabled.ID,
		AccountName:       env.accDisabled.Name,
		DriverType:        env.accDisabled.DriverType,
		ProviderKind:      offlinedownload.ProviderNative,
		SourceKind:        offlinedownload.SourceURL,
		Source:            "https://example.com/hidden.mkv",
		Name:              "hidden.mkv",
		ProviderTaskID:    "hidden-prov",
		Status:            driver.OfflineStatusPending,
		TargetParentID:    "0",
		TargetDisplayPath: "/",
		RemoteDelete:      true,
		CreatedAt:         float64(time.Now().Unix()) - 5,
		UpdatedAt:         float64(time.Now().Unix()) - 5,
	}); err != nil {
		t.Fatal(err)
	}
	// 用新恢复的 offlineSvc 替换以加载刚写入的持久化记录，重新构建 router 路由检查脱敏与停用过滤
	reloadedSvc := offlinedownload.New(offlinedownload.Options{
		Exec:     driverexec.New(env.provider, nil),
		Accounts: env.repos.Accounts,
		Repo:     env.repos.OfflineDownloads,
		DataDir:  env.dataDir,
	})
	keys := apikey.New(apikey.Options{Repo: env.repos.ApiKeys})
	env.offlineSvc = reloadedSvc
	env.router = NewRouter(Deps{
		AccountSvc:       account.NewService(account.Options{Accounts: env.repos.Accounts, AuthStates: env.repos.AuthStates}),
		ApiKeys:          keys,
		Uploads:          upload.NewManager(upload.Options{Exec: driverexec.New(env.provider, nil), Repo: env.repos.UploadTasks, DataDir: env.dataDir}),
		OfflineDownloads: reloadedSvc,
		DataDir:          env.dataDir,
	})

	t.Run("默认 refresh=false 不触发远端刷新、过滤停用账号且严禁泄露宿主机路径", func(t *testing.T) {
		res := env.callBearer(http.MethodGet, "/api/open/offline-download/tasks", env.offlineKey.Key, "")
		rawBody := res.Body.String()
		if strings.Contains(rawBody, "local_temp_path") || strings.Contains(rawBody, "magnet_diagnostics") {
			t.Fatalf("响应不应包含内部字段: %s", rawBody)
		}
		if strings.Contains(rawBody, env.dataDir) || strings.Contains(rawBody, "builtin_offline") {
			t.Fatalf("响应泄露了宿主机路径: %s", rawBody)
		}
		if strings.Contains(rawBody, "disabled-acc-task") {
			t.Fatalf("任务列表不应泄露停用账号任务: %s", rawBody)
		}
		var list openOfflineTaskListDTO
		decodeOpenData(t, res, &list)
		if list.Total != 3 || len(list.Items) != 3 || list.PollIntervalMs != 5000 {
			t.Fatalf("任务列表总数/轮询间隔异常: %+v", list)
		}
		env.drv1.mu.Lock()
		calls := env.drv1.refreshCalls
		env.drv1.mu.Unlock()
		if calls != 0 {
			t.Fatalf("默认列表查询不应触发驱动 RefreshOfflineTasks，实际调用 %d 次", calls)
		}
	})

	t.Run("状态筛选与分页以及单任务查询和停用拦截", func(t *testing.T) {
		res := env.callBearer(http.MethodGet, "/api/open/offline-download/tasks?status=failed&limit=1&offset=0", env.offlineKey.Key, "")
		var failedList openOfflineTaskListDTO
		decodeOpenData(t, res, &failedList)
		if failedList.Total != 1 || len(failedList.Items) != 1 || failedList.Items[0].TaskID != "builtin-sanitized" {
			t.Fatalf("failed 筛选异常: %+v", failedList)
		}

		resPage := env.callBearer(http.MethodGet, "/api/open/offline-download/tasks?status=active&limit=1&offset=1", env.offlineKey.Key, "")
		var activePage openOfflineTaskListDTO
		decodeOpenData(t, resPage, &activePage)
		if activePage.Total != 2 || len(activePage.Items) != 1 || activePage.Limit != 1 || activePage.Offset != 1 {
			t.Fatalf("active 分页异常: %+v", activePage)
		}

		if bad := env.callBearer(http.MethodGet, "/api/open/offline-download/tasks?status=invalid", env.offlineKey.Key, ""); bad.Code != http.StatusBadRequest {
			t.Fatalf("非法 status 应返回 400: %d", bad.Code)
		}

		singleRes := env.callBearer(http.MethodGet, "/api/open/offline-download/tasks/builtin-sanitized", env.offlineKey.Key, "")
		if strings.Contains(singleRes.Body.String(), env.dataDir) || strings.Contains(singleRes.Body.String(), "local_temp_path") {
			t.Fatalf("单任务响应泄露内部字段或宿主机路径: %s", singleRes.Body.String())
		}
		var detail openOfflineTaskDTO
		decodeOpenData(t, singleRes, &detail)
		if detail.TaskID != "builtin-sanitized" || detail.Error != "离线下载失败，请查看服务端日志" {
			t.Fatalf("单任务脱敏结果异常: %+v", detail)
		}

		disabledGet := env.callBearer(http.MethodGet, "/api/open/offline-download/tasks/disabled-acc-task", env.offlineKey.Key, "")
		if disabledGet.Code != http.StatusForbidden {
			t.Fatalf("停用账号任务单查应返回 403: %d %s", disabledGet.Code, disabledGet.Body.String())
		}
	})

	t.Run("显式刷新触发一次且受 3s 节流保护，全终态后 poll_interval_ms 降为 30000", func(t *testing.T) {
		env.drv1.mu.Lock()
		env.drv1.refreshUpdates = []driver.OfflineTaskUpdate{
			{ProviderTaskID: "prov-1", InfoHash: "hash-1", Status: driver.OfflineStatusSuccess, Progress: 100},
			{ProviderTaskID: "prov-2", InfoHash: "hash-2", Status: driver.OfflineStatusSuccess, Progress: 100},
		}
		env.drv1.mu.Unlock()

		r1 := env.callBearer(http.MethodPost, fmt.Sprintf("/api/open/offline-download/tasks/refresh?account_id=%d", env.acc1.ID), env.offlineKey.Key, "")
		var refreshed openOfflineTaskListDTO
		decodeOpenData(t, r1, &refreshed)
		if refreshed.PollIntervalMs != 30000 {
			t.Fatalf("全终态后 poll_interval_ms 应为 30000，实际: %d", refreshed.PollIntervalMs)
		}

		r2 := env.callBearer(http.MethodPost, fmt.Sprintf("/api/open/offline-download/tasks/refresh?account_id=%d", env.acc1.ID), env.offlineKey.Key, "")
		if r2.Code != http.StatusOK {
			t.Fatalf("二次节流刷新应成功返回: %d %s", r2.Code, r2.Body.String())
		}
		env.drv1.mu.Lock()
		calls := env.drv1.refreshCalls
		env.drv1.mu.Unlock()
		if calls != 1 {
			t.Fatalf("3s 节流内驱动应仅被调用 1 次，实际 %d 次", calls)
		}

		// 无 account_id 的全量刷新与 ?refresh=true 绝不得触发停用账号驱动
		if rAll := env.callBearer(http.MethodPost, "/api/open/offline-download/tasks/refresh", env.offlineKey.Key, ""); rAll.Code != http.StatusOK {
			t.Fatalf("无 account_id 刷新失败: %d %s", rAll.Code, rAll.Body.String())
		}
		if rListRef := env.callBearer(http.MethodGet, "/api/open/offline-download/tasks?refresh=true", env.offlineKey.Key, ""); rListRef.Code != http.StatusOK {
			t.Fatalf("无 account_id ?refresh=true 失败: %d %s", rListRef.Code, rListRef.Body.String())
		}
		env.drvDisabled.mu.Lock()
		disabledCalls := env.drvDisabled.refreshCalls
		env.drvDisabled.mu.Unlock()
		if disabledCalls != 0 {
			t.Fatalf("停用账号驱动不应被刷新，实际调用 %d 次", disabledCalls)
		}
	})

	t.Run("上游驱动错误脱敏而参数校验保留业务提示", func(t *testing.T) {
		// 非法链接协议（CodeValidation）应保留明确业务提示
		badURL := env.callBearer(http.MethodPost, "/api/open/offline-download/urls", env.offlineKey.Key,
			fmt.Sprintf(`{"account_id":%d,"provider_kind":"native","urls":["ftp://example.com/a.mkv"]}`, env.acc1.ID))
		if badURL.Code != http.StatusBadRequest || !strings.Contains(badURL.Body.String(), "ftp") {
			t.Fatalf("校验错误应保留具体业务提示: %d %s", badURL.Code, badURL.Body.String())
		}

		// 驱动错误（CodeDriverError）包含宿主机路径必须脱敏
		env.drv1.mu.Lock()
		env.drv1.addURLsErr = domain.Errorf(domain.CodeDriverError, "upstream fail at %s/driver.log", env.dataDir)
		env.drv1.mu.Unlock()
		defer func() {
			env.drv1.mu.Lock()
			env.drv1.addURLsErr = nil
			env.drv1.mu.Unlock()
		}()
		drvErrRes := env.callBearer(http.MethodPost, "/api/open/offline-download/urls", env.offlineKey.Key,
			fmt.Sprintf(`{"account_id":%d,"provider_kind":"native","urls":["https://example.com/c.mkv"]}`, env.acc1.ID))
		if drvErrRes.Code != http.StatusBadGateway {
			t.Fatalf("期望 502，实际: %d %s", drvErrRes.Code, drvErrRes.Body.String())
		}
		if strings.Contains(drvErrRes.Body.String(), env.dataDir) || strings.Contains(drvErrRes.Body.String(), "driver.log") {
			t.Fatalf("驱动错误未脱敏: %s", drvErrRes.Body.String())
		}
		if !strings.Contains(drvErrRes.Body.String(), "网盘服务异常") {
			t.Fatalf("驱动错误应回退标准文案: %s", drvErrRes.Body.String())
		}
	})
}

func TestOpenOfflineDeleteTorrentAndBatchDelete(t *testing.T) {
	env := newOpenOfflineTestEnv(t)

	// 创建 3 条启用账号任务
	addRes := env.callBearer(http.MethodPost, "/api/open/offline-download/urls", env.offlineKey.Key,
		fmt.Sprintf(`{"account_id":%d,"provider_kind":"native","urls":["https://example.com/1.mkv","https://example.com/2.mkv","https://example.com/3.mkv"]}`, env.acc1.ID))
	var tasks []openOfflineTaskDTO
	decodeOpenData(t, addRes, &tasks)
	if len(tasks) != 3 {
		t.Fatalf("创建任务数量异常: %+v", tasks)
	}

	// 单删默认 delete_source_file=false
	del1 := env.callBearer(http.MethodDelete, "/api/open/offline-download/tasks/"+tasks[0].TaskID, env.offlineKey.Key, "")
	if del1.Code != http.StatusOK {
		t.Fatalf("默认删除失败: %d %s", del1.Code, del1.Body.String())
	}
	// 单删显式 delete_source_file=true
	del2 := env.callBearer(http.MethodDelete, "/api/open/offline-download/tasks/"+tasks[1].TaskID+"?delete_source_file=true", env.offlineKey.Key, "")
	if del2.Code != http.StatusOK {
		t.Fatalf("带 delete_source_file=true 删除失败: %d %s", del2.Code, del2.Body.String())
	}

	env.drv1.mu.Lock()
	if len(env.drv1.deleteCalls) != 2 || env.drv1.deleteCalls[0].deleteSourceFile || !env.drv1.deleteCalls[1].deleteSourceFile {
		t.Fatalf("delete_source_file 透传异常: %#v", env.drv1.deleteCalls)
	}
	env.drv1.mu.Unlock()

	// 先对 acc2 创建一条任务后立即停用 acc2，测试批量删除中的停用拦截 + 正常删除共存
	addAcc2 := env.callBearer(http.MethodPost, "/api/open/offline-download/urls", env.offlineKey.Key,
		fmt.Sprintf(`{"account_id":%d,"provider_kind":"native","urls":["https://example.com/acc2.mkv"]}`, env.acc2.ID))
	var acc2Tasks []openOfflineTaskDTO
	decodeOpenData(t, addAcc2, &acc2Tasks)
	env.acc2.IsActive = false
	if err := env.repos.Accounts.Update(env.ctx, env.acc2); err != nil {
		t.Fatal(err)
	}

	// 单删停用账号任务应 403
	delDisabled := env.callBearer(http.MethodDelete, "/api/open/offline-download/tasks/"+acc2Tasks[0].TaskID, env.offlineKey.Key, "")
	if delDisabled.Code != http.StatusForbidden {
		t.Fatalf("单删停用账号任务应返回 403: %d %s", delDisabled.Code, delDisabled.Body.String())
	}

	// 批量删除：包含 tasks[2]（启用）、acc2Tasks[0]（已停用）、missing（不存在），且 delete_source_file=true
	batchBody, _ := json.Marshal(map[string]any{
		"task_ids":           []string{tasks[2].TaskID, acc2Tasks[0].TaskID, "missing-id"},
		"delete_source_file": true,
	})
	batchRes := env.callBearer(http.MethodPost, "/api/open/offline-download/tasks/batch-delete", env.offlineKey.Key, string(batchBody))
	var batchResult offlinedownload.BatchDeleteResult
	decodeOpenData(t, batchRes, &batchResult)
	if len(batchResult.DeletedTaskIDs) != 1 || batchResult.DeletedTaskIDs[0] != tasks[2].TaskID {
		t.Fatalf("批量删除成功项异常: %+v", batchResult)
	}
	if len(batchResult.FailedTaskIDs) != 2 {
		t.Fatalf("批量删除失败项数量异常: %+v", batchResult)
	}
	if !strings.Contains(batchResult.FailedMessages[acc2Tasks[0].TaskID], "停用") {
		t.Fatalf("停用账号失败文案异常: %+v", batchResult.FailedMessages)
	}
	env.drv1.mu.Lock()
	if len(env.drv1.deleteCalls) != 3 || !env.drv1.deleteCalls[2].deleteSourceFile {
		t.Fatalf("批量删除未透传 delete_source_file=true: %#v", env.drv1.deleteCalls)
	}
	env.drv1.mu.Unlock()

	// 批量删除中上游驱动返回含宿主机路径的 CodeDriverError 时，failed_messages 必须脱敏
	addErrTask := env.callBearer(http.MethodPost, "/api/open/offline-download/urls", env.offlineKey.Key,
		fmt.Sprintf(`{"account_id":%d,"provider_kind":"native","urls":["https://example.com/del-err.mkv"]}`, env.acc1.ID))
	var errTasks []openOfflineTaskDTO
	decodeOpenData(t, addErrTask, &errTasks)
	env.drv1.mu.Lock()
	env.drv1.deleteErr = domain.Errorf(domain.CodeDriverError, "remote delete failed: %s/token.json", env.dataDir)
	env.drv1.mu.Unlock()
	errBatchBody, _ := json.Marshal(map[string]any{
		"task_ids":           []string{errTasks[0].TaskID},
		"delete_source_file": true,
	})
	errBatchRes := env.callBearer(http.MethodPost, "/api/open/offline-download/tasks/batch-delete", env.offlineKey.Key, string(errBatchBody))
	env.drv1.mu.Lock()
	env.drv1.deleteErr = nil
	env.drv1.mu.Unlock()
	if strings.Contains(errBatchRes.Body.String(), env.dataDir) || strings.Contains(errBatchRes.Body.String(), "token.json") {
		t.Fatalf("批量删除失败文案泄露了宿主机路径: %s", errBatchRes.Body.String())
	}
	var errBatchResult offlinedownload.BatchDeleteResult
	decodeOpenData(t, errBatchRes, &errBatchResult)
	if len(errBatchResult.FailedTaskIDs) != 1 || errBatchResult.FailedMessages[errTasks[0].TaskID] != "网盘服务异常" {
		t.Fatalf("批量删除驱动错误未正确脱敏: %+v", errBatchResult)
	}

	t.Run("BT 种子解析限制与提交", func(t *testing.T) {
		// 非 .torrent 后缀拒绝
		badExt := env.uploadTorrent("/api/open/offline-download/torrent/prepare", env.offlineKey.Key, env.acc1.ID, "movie.txt", []byte("abc"))
		if badExt.Code != http.StatusBadRequest {
			t.Fatalf("非 .torrent 后缀应返回 400: %d %s", badExt.Code, badExt.Body.String())
		}

		// 超过 16 MiB 拒绝
		oversized := bytes.Repeat([]byte("a"), maxOfflineTorrentSize+1024)
		tooBig := env.uploadTorrent("/api/open/offline-download/torrent/prepare", env.offlineKey.Key, env.acc1.ID, "big.torrent", oversized)
		if tooBig.Code != http.StatusBadRequest || !strings.Contains(tooBig.Body.String(), "16 MiB") {
			t.Fatalf("超 16 MiB 种子应返回 400: %d %s", tooBig.Code, tooBig.Body.String())
		}

		// 停用账号拒绝
		disabledPrep := env.uploadTorrent("/api/open/offline-download/torrent/prepare", env.offlineKey.Key, env.accDisabled.ID, "ok.torrent", []byte("d8:announce4:testee"))
		if disabledPrep.Code != http.StatusForbidden {
			t.Fatalf("停用账号上传种子应返回 403: %d %s", disabledPrep.Code, disabledPrep.Body.String())
		}

		// 合法解析 + 提交
		prepRes := env.uploadTorrent("/api/open/offline-download/torrent/prepare", env.offlineKey.Key, env.acc1.ID, "demo.torrent", []byte("d8:announce4:testee"))
		var prep offlinedownload.TorrentPreparation
		decodeOpenData(t, prepRes, &prep)
		if prep.PreparationID == "" || len(prep.Files) != 2 {
			t.Fatalf("种子解析结果异常: %+v", prep)
		}

		addBTRes := env.callBearer(http.MethodPost, "/api/open/offline-download/torrent", env.offlineKey.Key,
			fmt.Sprintf(`{"account_id":%d,"preparation_id":%q,"wanted":[0],"target_parent_id":"dir-1","target_display_path":"/云下载"}`, env.acc1.ID, prep.PreparationID))
		if strings.Contains(addBTRes.Body.String(), "local_temp_path") {
			t.Fatalf("BT 任务响应不应包含 local_temp_path")
		}
		var btTask openOfflineTaskDTO
		decodeOpenData(t, addBTRes, &btTask)
		if btTask.TaskID == "" || btTask.SourceKind != offlinedownload.SourceTorrent || btTask.InfoHash != "bt-hash-001" {
			t.Fatalf("BT 任务提交结果异常: %+v", btTask)
		}
	})

	// 确认临时上传目录没有残留种子文件
	entries, err := os.ReadDir(filepath.Join(env.dataDir, "upload_tasks"))
	if err == nil && len(entries) != 0 {
		t.Fatalf("种子临时文件未清理: %#v", entries)
	}
}

func TestOpenOfflineHandoffCapabilitiesAndRefreshTolerance(t *testing.T) {
	env := newOpenOfflineTestEnv(t)

	t.Run("115 与光鸭 delete_source_file_supported 区分", func(t *testing.T) {
		accRes := env.callBearer(http.MethodGet, "/api/open/offline-download/accounts", env.offlineKey.Key, "")
		var accounts []openOfflineAccountDTO
		decodeOpenData(t, accRes, &accounts)
		byID := make(map[int64]openOfflineAccountDTO, len(accounts))
		for _, a := range accounts {
			byID[a.ID] = a
		}
		if byID[env.acc1.ID].Capabilities == nil || !byID[env.acc1.ID].Capabilities.DeleteSourceFileSupported {
			t.Fatalf("115_open 应支持删网盘源文件: %+v", byID[env.acc1.ID].Capabilities)
		}
		if byID[env.acc2.ID].Capabilities == nil || byID[env.acc2.ID].Capabilities.DeleteSourceFileSupported {
			t.Fatalf("guangya 不应声明支持删网盘源文件: %+v", byID[env.acc2.ID].Capabilities)
		}

		capRes := env.callBearer(http.MethodGet, fmt.Sprintf("/api/open/offline-download/capabilities?account_id=%d", env.acc2.ID), env.offlineKey.Key, "")
		var capDTO openOfflineCapabilitiesDTO
		decodeOpenData(t, capRes, &capDTO)
		if capDTO.DeleteSourceFileSupported {
			t.Fatalf("单查光鸭能力 delete_source_file_supported 应为 false: %+v", capDTO)
		}
	})

	t.Run("Builtin 交棒上传全程可见且支持删除与删源文件", func(t *testing.T) {
		tmpFile := filepath.Join(t.TempDir(), "movie.mkv")
		if err := os.WriteFile(tmpFile, []byte("hello-video"), 0o644); err != nil {
			t.Fatal(err)
		}
		groupID := "builtin-handoff-001"
		_, err := env.uploadMgr.CreateServerLocalTask(env.ctx, upload.ServerLocalCreateParams{
			ClientTaskID:      upload.OfflineHandoffClientID(groupID, 0),
			AccountID:         env.acc1.ID,
			AccountName:       env.acc1.Name,
			DriverType:        env.acc1.DriverType,
			FileName:          "movie.mkv",
			DisplayName:       "movie.mkv",
			TargetPath:        "dir-root-1",
			TargetDisplayPath: "/云下载",
			LocalPath:         tmpFile,
			CleanupLocalMode:  upload.CleanupLocalFileOnSuccess,
			CleanupLocalPath:  tmpFile,
			TotalBytes:        int64(len("hello-video")),
			ConflictPolicy:    "overwrite",
		})
		if err != nil {
			t.Fatalf("创建交棒上传任务失败: %v", err)
		}

		// 等待上传完成并验证 Open API 列表与单查均可见（不 404）
		var gotTask openOfflineTaskDTO
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			getRes := env.callBearer(http.MethodGet, "/api/open/offline-download/tasks/"+groupID, env.offlineKey.Key, "")
			if getRes.Code == http.StatusOK {
				decodeOpenData(t, getRes, &gotTask)
				if gotTask.Status == driver.OfflineStatusSuccess {
					break
				}
			}
			time.Sleep(30 * time.Millisecond)
		}
		if gotTask.TaskID != groupID || gotTask.Status != driver.OfflineStatusSuccess || !gotTask.DeleteSourceFileSupported || gotTask.FileID == "" {
			t.Fatalf("交棒任务最终态异常: %+v", gotTask)
		}

		listRes := env.callBearer(http.MethodGet, fmt.Sprintf("/api/open/offline-download/tasks?account_id=%d", env.acc1.ID), env.offlineKey.Key, "")
		var list openOfflineTaskListDTO
		decodeOpenData(t, listRes, &list)
		found := false
		for _, item := range list.Items {
			if item.TaskID == groupID {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("交棒任务未出现在列表结果中: %+v", list.Items)
		}

		// 删除交棒任务并开启 delete_source_file=true
		delRes := env.callBearer(http.MethodDelete, "/api/open/offline-download/tasks/"+groupID+"?delete_source_file=true", env.offlineKey.Key, "")
		if delRes.Code != http.StatusOK {
			t.Fatalf("删除交棒任务失败: %d %s", delRes.Code, delRes.Body.String())
		}
		env.drv1.mu.Lock()
		deletedFiles := append([]string(nil), env.drv1.deletedFileIDs...)
		env.drv1.mu.Unlock()
		if len(deletedFiles) != 1 || deletedFiles[0] != gotTask.FileID {
			t.Fatalf("删除交棒任务未同步删除已上传文件: got=%#v want=%q", deletedFiles, gotTask.FileID)
		}
		afterDel := env.callBearer(http.MethodGet, "/api/open/offline-download/tasks/"+groupID, env.offlineKey.Key, "")
		if afterDel.Code != http.StatusNotFound {
			t.Fatalf("删除后应返回 404，实际: %d %s", afterDel.Code, afterDel.Body.String())
		}
	})

	t.Run("全量刷新单账号异常不拖垮健康账号", func(t *testing.T) {
		addRes := env.callBearer(http.MethodPost, "/api/open/offline-download/urls", env.offlineKey.Key,
			fmt.Sprintf(`{"account_id":%d,"provider_kind":"native","urls":["https://example.com/healthy.mkv"]}`, env.acc1.ID))
		var created1 []openOfflineTaskDTO
		decodeOpenData(t, addRes, &created1)

		addRes2 := env.callBearer(http.MethodPost, "/api/open/offline-download/urls", env.offlineKey.Key,
			fmt.Sprintf(`{"account_id":%d,"provider_kind":"native","urls":["https://example.com/broken.mkv"]}`, env.acc2.ID))
		var created2 []openOfflineTaskDTO
		decodeOpenData(t, addRes2, &created2)

		env.drv1.mu.Lock()
		env.drv1.refreshUpdates = []driver.OfflineTaskUpdate{
			{ProviderTaskID: created1[0].ProviderTaskID, InfoHash: created1[0].InfoHash, Status: driver.OfflineStatusSuccess, Progress: 100},
		}
		env.drv1.mu.Unlock()
		env.drv2.mu.Lock()
		env.drv2.refreshErr = domain.Errorf(domain.CodeAuthExpired, "token expired")
		env.drv2.mu.Unlock()
		defer func() {
			env.drv2.mu.Lock()
			env.drv2.refreshErr = nil
			env.drv2.mu.Unlock()
		}()

		// 全量刷新单账号异常不拖垮健康账号：返回 200 且包含 acc1 已更新为 success 的任务
		refAll := env.callBearer(http.MethodPost, "/api/open/offline-download/tasks/refresh", env.offlineKey.Key, "")
		if refAll.Code != http.StatusOK {
			t.Fatalf("全量刷新单账号异常不应导致整接口失败: %d %s", refAll.Code, refAll.Body.String())
		}
		var list openOfflineTaskListDTO
		decodeOpenData(t, refAll, &list)
		foundSuccess := false
		for _, item := range list.Items {
			if item.TaskID == created1[0].TaskID && item.Status == driver.OfflineStatusSuccess {
				foundSuccess = true
			}
		}
		if !foundSuccess {
			t.Fatalf("健康账号任务应刷新成功: %+v", list.Items)
		}

		// 显式刷新独立故障单账号（未进入退避状态）应返回错误
		envSingle := newOpenOfflineTestEnv(t)
		addSingle := envSingle.callBearer(http.MethodPost, "/api/open/offline-download/urls", envSingle.offlineKey.Key,
			fmt.Sprintf(`{"account_id":%d,"provider_kind":"native","urls":["https://example.com/broken2.mkv"]}`, envSingle.acc2.ID))
		if addSingle.Code != http.StatusOK {
			t.Fatalf("预置单账号任务失败: %d %s", addSingle.Code, addSingle.Body.String())
		}
		envSingle.drv2.mu.Lock()
		envSingle.drv2.refreshErr = domain.Errorf(domain.CodeAuthExpired, "token expired")
		envSingle.drv2.mu.Unlock()
		refSingle := envSingle.callBearer(http.MethodPost, fmt.Sprintf("/api/open/offline-download/tasks/refresh?account_id=%d", envSingle.acc2.ID), envSingle.offlineKey.Key, "")
		if refSingle.Code == http.StatusOK {
			t.Fatalf("显式刷新故障单账号应报错，实际 200: %s", refSingle.Body.String())
		}
	})
}
