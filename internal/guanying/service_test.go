package guanying

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"litepan/internal/domain"
	"litepan/internal/settings"
	"litepan/internal/store"
)

func newTestSettings(t *testing.T) *settings.Service {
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
	svc, err := settings.New(ctx, repos.Configs)
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

func TestConfigCRUDAndTokenMasking(t *testing.T) {
	ctx := context.Background()
	settingsSvc := newTestSettings(t)

	var gotAuth string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		_, _ = io.WriteString(w, `{"code":0,"message":"success","data":[{"id":11,"name":"115strm","type":"webdav","mount_path":"/dav/115strm"}]}`)
	}))
	defer upstream.Close()

	svc := New(Options{Settings: settingsSvc, StrmDir: t.TempDir()})

	if st := svc.State(); st.Items == nil || len(st.Items) != 0 {
		t.Fatalf("初始 State 应为空切片: %+v", st)
	}

	// 新建时缺少 token 或传掩码应报错
	if _, err := svc.Replace(ctx, []UpdateRequest{{Name: "观影", ServerURL: upstream.URL, Token: ""}}); err == nil || !strings.Contains(err.Error(), "请填写观影 Webhook 令牌") {
		t.Fatalf("空 token 应校验失败: %v", err)
	}
	if _, err := svc.Replace(ctx, []UpdateRequest{{Name: "观影", ServerURL: upstream.URL, Token: maskedToken}}); err == nil || !strings.Contains(err.Error(), "请填写观影 Webhook 令牌") {
		t.Fatalf("新建传掩码 token 应校验失败: %v", err)
	}
	if _, err := svc.Replace(ctx, []UpdateRequest{{Name: "观影", ServerURL: "127.0.0.1:8080", Token: "gy_whk_abc"}}); err == nil {
		t.Fatalf("无协议 server_url 应校验失败")
	}

	// 正常创建，尾部 / 应被裁剪，返回中脱敏且不泄露明文
	st, err := svc.Replace(ctx, []UpdateRequest{{
		Name:      "主观影",
		ServerURL: upstream.URL + "///",
		Token:     "gy_whk_secret123",
	}})
	if err != nil {
		t.Fatalf("创建配置失败: %v", err)
	}
	if len(st.Items) != 1 {
		t.Fatalf("配置数量异常: %+v", st.Items)
	}
	item := st.Items[0]
	if !strings.HasPrefix(item.ID, "gy-") {
		t.Fatalf("ID 应以 gy- 开头: %q", item.ID)
	}
	if item.ServerURL != upstream.URL {
		t.Fatalf("ServerURL 未裁剪尾斜杠: %q", item.ServerURL)
	}
	if item.Token != "********" || !item.HasToken {
		t.Fatalf("Token 脱敏异常: token=%q has_token=%v", item.Token, item.HasToken)
	}

	// 更新时传 "" 或 "********" 应保留原明文 token
	st2, err := svc.Replace(ctx, []UpdateRequest{{
		ID:        item.ID,
		Name:      "主观影-改名",
		ServerURL: upstream.URL,
		Token:     "********",
	}})
	if err != nil || len(st2.Items) != 1 || st2.Items[0].Token != "********" || !st2.Items[0].HasToken {
		t.Fatalf("掩码保留更新失败: st=%+v err=%v", st2, err)
	}
	if _, err := svc.Replace(ctx, []UpdateRequest{{
		ID:        item.ID,
		Name:      "主观影-空Token保留",
		ServerURL: upstream.URL,
		Token:     "",
	}}); err != nil {
		t.Fatalf("空 token 保留更新失败: %v", err)
	}

	res, err := svc.TestUpdate(ctx, UpdateRequest{ID: item.ID, ServerURL: upstream.URL, Token: "********"})
	if err != nil || !res.OK || res.StorageCount != 1 {
		t.Fatalf("复用保存 token 测试失败: res=%+v err=%v", res, err)
	}
	if gotAuth != "Bearer gy_whk_secret123" {
		t.Fatalf("Authorization 应为原明文 token: got=%q", gotAuth)
	}

	// 重复名称应被拒绝
	if _, err := svc.Replace(ctx, []UpdateRequest{
		{Name: "观影A", ServerURL: upstream.URL, Token: "tok-1"},
		{Name: "观影a", ServerURL: upstream.URL, Token: "tok-2"},
	}); err == nil {
		t.Fatalf("重名配置应被拒绝")
	}
}

func TestConnectionErrors(t *testing.T) {
	ctx := context.Background()
	settingsSvc := newTestSettings(t)

	statusCode := http.StatusNotFound
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(statusCode)
		_, _ = io.WriteString(w, `{"code":404,"message":"not found"}`)
	}))
	defer upstream.Close()

	svc := New(Options{Settings: settingsSvc, StrmDir: t.TempDir()})
	if _, err := svc.Replace(ctx, []UpdateRequest{{Name: "观影", ServerURL: upstream.URL, Token: "gy_whk_test"}}); err != nil {
		t.Fatal(err)
	}

	statusCode = http.StatusNotFound
	if _, err := svc.Test(ctx); err == nil || !strings.Contains(err.Error(), "观影服务端未支持原生联动接口") {
		t.Fatalf("404 应返回升级提示: %v", err)
	}

	statusCode = http.StatusUnauthorized
	if _, err := svc.Test(ctx); err == nil || !strings.Contains(err.Error(), "观影 Webhook 令牌无效或已过期") {
		t.Fatalf("401 应返回令牌无效提示: %v", err)
	}

	statusCode = http.StatusForbidden
	if _, err := svc.Test(ctx); err == nil || !strings.Contains(err.Error(), "观影 Webhook 令牌无效或已过期") {
		t.Fatalf("403 应返回令牌无效提示: %v", err)
	}
}

func TestIncrementalZeroMappingAndPriorities(t *testing.T) {
	ctx := context.Background()
	settingsSvc := newTestSettings(t)

	// 创建真实临时目录和符号链接目录以验证 EvalSymlinks 行为
	baseTmp := t.TempDir()
	realStrmDir := filepath.Join(baseTmp, "real-strm")
	if err := os.MkdirAll(filepath.Join(realStrmDir, "云下载"), 0o755); err != nil {
		t.Fatal(err)
	}
	linkStrmDir := filepath.Join(baseTmp, "link-strm")
	if err := os.Symlink(realStrmDir, linkStrmDir); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var storagesResp []Storage
	type receivedCall struct {
		source string
		auth   string
		body   webhookRefreshPayload
	}
	var calls []receivedCall

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case webhookStoragesPath:
			mu.Lock()
			data := append([]Storage(nil), storagesResp...)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "message": "success", "data": data})
		case webhookRefreshPath:
			var payload webhookRefreshPayload
			_ = json.NewDecoder(r.Body).Decode(&payload)
			mu.Lock()
			calls = append(calls, receivedCall{
				source: r.Header.Get(webhookSourceHeader),
				auth:   r.Header.Get("Authorization"),
				body:   payload,
			})
			mu.Unlock()
			_, _ = io.WriteString(w, `{"code":0,"message":"success","data":{"accepted":true,"blocked":false,"refreshed_cache":true,"scan_queued":true,"message":"ok"}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	accounts := []*domain.Account{
		{
			ID: 1, Name: "115STRM", DriverType: "localfs", IsActive: true,
			Config: fmt.Sprintf(`{"root_path":%q}`, realStrmDir),
		},
		{
			ID: 2, Name: "movie-only", DriverType: "localfs", IsActive: true,
			Config: fmt.Sprintf(`{"root_path":%q}`, filepath.Join(realStrmDir, "云下载")),
		},
		{
			ID: 3, Name: "inactive-fs", DriverType: "localfs", IsActive: false,
			Config: fmt.Sprintf(`{"root_path":%q}`, realStrmDir),
		},
	}

	svc := New(Options{
		Settings: settingsSvc,
		StrmDir:  linkStrmDir,
		ListAccounts: func(context.Context) ([]*domain.Account, error) {
			return accounts, nil
		},
	})
	st, err := svc.Replace(ctx, []UpdateRequest{{Name: "观影", ServerURL: upstream.URL, Token: "gy_whk_1"}})
	if err != nil {
		t.Fatal(err)
	}
	cfgID := st.Items[0].ID

	t.Run("Priority 2: /dav/<accountName> 零映射换算与目录归并", func(t *testing.T) {
		mu.Lock()
		storagesResp = []Storage{{ID: 11, Name: "我的115", Type: "webdav", MountPath: "/prefix/dav/115strm"}}
		calls = nil
		mu.Unlock()

		res, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   11,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes: []PathChange{
				{RelPath: "云下载/沙丘2 (2024)/沙丘2.strm", TaskRelDir: "云下载", UpdateType: "Created"},
				{RelPath: "云下载/沙丘2 (2024)/movie.nfo", TaskRelDir: "云下载", UpdateType: "Modified"},
				{RelPath: "云下载/平铺电影.strm", TaskRelDir: "云下载", UpdateType: "Created"},
				{RelPath: "云下载/旧片/old.strm", TaskRelDir: "云下载", UpdateType: "Deleted"},
			},
		})
		if err != nil {
			t.Fatalf("Refresh 失败: %v", err)
		}
		if res.Mode != "path" || res.StorageID != 11 || res.StorageName != "我的115" || res.PathsCount != 3 {
			t.Fatalf("RefreshResult 异常: %+v", res)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(calls) != 1 {
			t.Fatalf("应仅调用一次 refresh: %+v", calls)
		}
		if calls[0].source != "litepan" || calls[0].auth != "Bearer gy_whk_1" {
			t.Fatalf("请求头异常: %+v", calls[0])
		}
		wantPaths := []string{"/云下载/平铺电影.strm", "/云下载/旧片", "/云下载/沙丘2 (2024)"}
		if calls[0].body.StorageID != 11 || !slices.Equal(calls[0].body.Paths, wantPaths) {
			t.Fatalf("发送载荷异常: got=%+v wantPaths=%v", calls[0].body, wantPaths)
		}
	})

	t.Run("Priority 2: /dav/<accountName>/<subPath> 越界变动跳过", func(t *testing.T) {
		mu.Lock()
		storagesResp = []Storage{{ID: 12, Name: "仅云下载", Type: "webdav", MountPath: "/dav/115strm/云下载"}}
		calls = nil
		mu.Unlock()

		// 变动在 剧集 下，不在 /dav/115strm/云下载 下
		res, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   12,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes: []PathChange{
				{RelPath: "剧集/三体/S01E01.strm", TaskRelDir: "剧集", UpdateType: "Created"},
			},
		})
		if err != nil {
			t.Fatalf("Refresh 失败: %v", err)
		}
		if res.Mode != "skipped" || res.SkipReason != "本次改动路径不涉及所选观影存储源，已跳过通知" {
			t.Fatalf("越界改动应跳过: %+v", res)
		}
		if len(calls) != 0 {
			t.Fatalf("跳过时不应发送 refresh 请求: %+v", calls)
		}

		// 变动在 云下载 下，自动去掉前缀并归并
		res2, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   12,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes: []PathChange{
				{RelPath: "云下载/沙丘2 (2024)/沙丘2.strm", TaskRelDir: "云下载", UpdateType: "Created"},
				{RelPath: "云下载/顶层电影.strm", TaskRelDir: "云下载", UpdateType: "Created"},
			},
		})
		if err != nil {
			t.Fatalf("Refresh 失败: %v", err)
		}
		if res2.Mode != "path" || res2.PathsCount != 2 {
			t.Fatalf("结果异常: %+v", res2)
		}
		wantPaths := []string{"/沙丘2 (2024)", "/顶层电影.strm"}
		if len(calls) != 1 || !slices.Equal(calls[0].body.Paths, wantPaths) {
			t.Fatalf("子目录挂载路径换算异常: got=%+v want=%v", calls, wantPaths)
		}
	})

	t.Run("Priority 3: 按 Storage.Name 匹配活跃 localfs 账号", func(t *testing.T) {
		mu.Lock()
		storagesResp = []Storage{{ID: 13, Name: "movie-only", Type: "openlist", MountPath: "/custom/mount"}}
		calls = nil
		mu.Unlock()

		res, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   13,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes: []PathChange{
				{RelPath: "云下载/阿凡达/阿凡达.strm", TaskRelDir: "云下载", UpdateType: "Created"},
			},
		})
		if err != nil {
			t.Fatalf("Refresh 失败: %v", err)
		}
		if res.Mode != "path" || len(calls) != 1 || !slices.Equal(calls[0].body.Paths, []string{"/阿凡达"}) {
			t.Fatalf("Priority 3 匹配异常: res=%+v calls=%+v", res, calls)
		}
	})

	t.Run("Priority 4: 无匹配 localfs 账号时按 MountPath 尾段剥离或直用 strmDir", func(t *testing.T) {
		mu.Lock()
		storagesResp = []Storage{
			{ID: 14, Name: "外部网盘A", Type: "webdav", MountPath: "/remote/share/云下载"},
			{ID: 15, Name: "外部网盘B", Type: "webdav", MountPath: "/remote/other"},
		}
		calls = nil
		mu.Unlock()

		resA, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   14,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes: []PathChange{
				{RelPath: "云下载/黑客帝国/matrix.strm", TaskRelDir: "云下载", UpdateType: "Created"},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if resA.Mode != "path" || len(calls) != 1 || !slices.Equal(calls[0].body.Paths, []string{"/黑客帝国"}) {
			t.Fatalf("Priority 4 尾段剥离异常: res=%+v calls=%+v", resA, calls)
		}

		mu.Lock()
		calls = nil
		mu.Unlock()
		resB, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   15,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes: []PathChange{
				{RelPath: "云下载/黑客帝国/matrix.strm", TaskRelDir: "云下载", UpdateType: "Created"},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if resB.Mode != "path" || len(calls) != 1 || !slices.Equal(calls[0].body.Paths, []string{"/云下载/黑客帝国"}) {
			t.Fatalf("Priority 4 直用相对路径异常: res=%+v calls=%+v", resB, calls)
		}
	})

	t.Run("Priority 1: 显式 strm_path_maps 优先", func(t *testing.T) {
		if _, err := svc.Replace(ctx, []UpdateRequest{{
			ID:           cfgID,
			Name:         "观影",
			ServerURL:    upstream.URL,
			Token:        "********",
			StrmPathMaps: "云下载=>/mapped/movies",
		}}); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		storagesResp = []Storage{{ID: 11, Name: "115strm", Type: "webdav", MountPath: "/dav/115strm"}}
		calls = nil
		mu.Unlock()

		res, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   11,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes: []PathChange{
				{RelPath: "云下载/盗梦空间/inception.strm", TaskRelDir: "云下载", UpdateType: "Created"},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.Mode != "path" || len(calls) != 1 || !slices.Equal(calls[0].body.Paths, []string{"/mapped/movies/盗梦空间"}) {
			t.Fatalf("Priority 1 显式映射异常: res=%+v calls=%+v", res, calls)
		}
	})
}

func TestIncrementalSkipsFallbacksBatchingAndResponseErrors(t *testing.T) {
	ctx := context.Background()
	settingsSvc := newTestSettings(t)

	var mu sync.Mutex
	var batches [][]string
	var rawBodies []map[string]any
	respJSON := `{"code":0,"message":"success","data":{"accepted":true,"blocked":false,"message":"ok"}}`

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case webhookStoragesPath:
			_, _ = io.WriteString(w, `{"code":0,"message":"success","data":[{"id":11,"name":"115strm","type":"webdav","mount_path":"/dav/115strm"}]}`)
		case webhookRefreshPath:
			bodyBytes, _ := io.ReadAll(r.Body)
			var raw map[string]any
			_ = json.Unmarshal(bodyBytes, &raw)
			var payload webhookRefreshPayload
			_ = json.Unmarshal(bodyBytes, &payload)
			mu.Lock()
			rawBodies = append(rawBodies, raw)
			batches = append(batches, payload.Paths)
			out := respJSON
			mu.Unlock()
			_, _ = io.WriteString(w, out)
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	svc := New(Options{Settings: settingsSvc, StrmDir: t.TempDir()})
	st, err := svc.Replace(ctx, []UpdateRequest{{Name: "观影", ServerURL: upstream.URL, Token: "gy_whk_batch"}})
	if err != nil {
		t.Fatal(err)
	}
	cfgID := st.Items[0].ID

	// 1. 有上游无变动 -> skipped
	res, err := svc.Refresh(ctx, RefreshRequest{
		ConfigID: cfgID, Mode: ModeStorage, StorageID: 11, ScanMode: ScanModeIncremental, HasUpstream: true,
	})
	if err != nil || res.Mode != "skipped" || res.SkipReason != "本次上游任务无路径变动，已跳过通知观影" {
		t.Fatalf("无变动应跳过: res=%+v err=%v", res, err)
	}

	// 2. 无上游 -> 默认 skip
	res, err = svc.Refresh(ctx, RefreshRequest{
		ConfigID: cfgID, Mode: ModeStorage, StorageID: 11, ScanMode: ScanModeIncremental, HasUpstream: false,
	})
	if err != nil || res.Mode != "skipped" || !res.Fallback || !strings.Contains(res.SkipReason, "前面没有 STRM 或刮削步骤") {
		t.Fatalf("无上游默认应跳过: res=%+v err=%v", res, err)
	}

	// 3. 120 条变动路径 -> 分 2 批（100 + 20），且 global 模式省略 storage_id
	changes := make([]PathChange, 0, 120)
	for i := 0; i < 120; i++ {
		changes = append(changes, PathChange{
			RelPath:    fmt.Sprintf("电影/片%03d/movie.strm", i),
			TaskRelDir: "电影",
			UpdateType: "Created",
		})
	}
	res, err = svc.Refresh(ctx, RefreshRequest{
		ConfigID: cfgID, Mode: ModeGlobal, ScanMode: ScanModeIncremental, HasUpstream: true, Changes: changes,
	})
	if err != nil || res.Mode != "path" || res.PathsCount != 120 {
		t.Fatalf("120 条分批失败: res=%+v err=%v", res, err)
	}
	mu.Lock()
	if len(batches) != 2 || len(batches[0]) != 100 || len(batches[1]) != 20 {
		t.Fatalf("分批数量异常: len=%d first=%d second=%d", len(batches), len(batches[0]), len(batches[1]))
	}
	if _, hasStorageID := rawBodies[0]["storage_id"]; hasStorageID {
		t.Fatalf("global 模式应省略 storage_id: %+v", rawBodies[0])
	}
	batches = nil
	rawBodies = nil
	mu.Unlock()

	// 4. 超过 200 条 -> 默认 skip
	tooMany := make([]PathChange, 0, 205)
	for i := 0; i < 205; i++ {
		tooMany = append(tooMany, PathChange{
			RelPath:    fmt.Sprintf("电影/多片%03d/movie.strm", i),
			TaskRelDir: "电影",
			UpdateType: "Created",
		})
	}
	res, err = svc.Refresh(ctx, RefreshRequest{
		ConfigID: cfgID, Mode: ModeStorage, StorageID: 11, ScanMode: ScanModeIncremental, HasUpstream: true, Changes: tooMany,
	})
	if err != nil || res.Mode != "skipped" || !res.Fallback {
		t.Fatalf("超过 200 条默认应跳过: res=%+v err=%v", res, err)
	}

	// 5. full 模式省略 paths，并且遇到 blocked=true 返回友好拦截错误
	mu.Lock()
	respJSON = `{"code":0,"message":"success","data":{"accepted":false,"blocked":true,"message":"已开启全量扫描安全保护"}}`
	mu.Unlock()
	_, err = svc.Refresh(ctx, RefreshRequest{
		ConfigID: cfgID, Mode: ModeStorage, StorageID: 11, ScanMode: ScanModeFull,
	})
	if err == nil || !strings.Contains(err.Error(), "观影已拦截全量扫描请求：已开启全量扫描安全保护") {
		t.Fatalf("blocked 响应应返回拦截错误: %v", err)
	}
	mu.Lock()
	if len(rawBodies) != 1 {
		t.Fatalf("full 应发送一次请求: %+v", rawBodies)
	}
	if _, hasPaths := rawBodies[0]["paths"]; hasPaths {
		t.Fatalf("full 模式应省略 paths: %+v", rawBodies[0])
	}
	// 6. accepted=false & blocked=false 返回未匹配错误
	respJSON = `{"code":0,"message":"success","data":{"accepted":false,"blocked":false,"message":"没有命中任何路径映射"}}`
	mu.Unlock()
	_, err = svc.Refresh(ctx, RefreshRequest{
		ConfigID: cfgID, Mode: ModeGlobal, Paths: []string{"/unmapped/a"},
	})
	if err == nil || !strings.Contains(err.Error(), "观影未匹配到目标存储源：没有命中任何路径映射") {
		t.Fatalf("unaccepted 响应应返回未匹配错误: %v", err)
	}
}

func TestConsolidatePathsAncestorFolding(t *testing.T) {
	got := consolidatePaths([]mappedChange{
		{path: "/剧集/三体/Season 1/S01E01.strm", updateType: "Created", mappedTaskRoot: "/剧集"},
		{path: "/剧集/三体/Season 2", updateType: "Deleted", isDir: true, mappedTaskRoot: "/剧集"},
		{path: "/剧集/三体", updateType: "Modified", isDir: true, mappedTaskRoot: "/剧集"},
		{path: "/剧集/旧剧/Season 1/S01E01.strm", updateType: "Deleted", mappedTaskRoot: "/剧集"},
		{path: "/剧集/旧剧", updateType: "Deleted", isDir: true, mappedTaskRoot: "/剧集"},
		{path: "/剧集", updateType: "Modified", isDir: true, mappedTaskRoot: "/剧集"},
	})
	want := []string{"/剧集/三体", "/剧集/旧剧"}
	if !slices.Equal(got, want) {
		t.Fatalf("祖先折叠结果不符: got=%v want=%v", got, want)
	}

	bulkDeleted := make([]mappedChange, 0, 205)
	for i := 1; i <= 205; i++ {
		bulkDeleted = append(bulkDeleted, mappedChange{
			path:           fmt.Sprintf("/剧集/长剧/Season 1/E%03d.strm", i),
			updateType:     "Deleted",
			mappedTaskRoot: "/剧集",
		})
	}
	if gotBulk := consolidatePaths(bulkDeleted); !slices.Equal(gotBulk, []string{"/剧集/长剧/Season 1"}) {
		t.Fatalf("批量删除文件应折叠为父目录: got=%v", gotBulk)
	}
}

func TestGuanyingHTTPErrorReadsErrorField(t *testing.T) {
	err := guanyingHTTPError(http.StatusBadRequest, []byte(`{"success":false,"error":"无效的 storage_id 参数"}`))
	if !strings.Contains(err.Error(), "无效的 storage_id 参数") {
		t.Fatalf("应解析 error 字段: %v", err)
	}
}
