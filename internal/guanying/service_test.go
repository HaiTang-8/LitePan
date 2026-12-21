package guanying

import (
	"context"
	"encoding/json"
	"errors"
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
	"litepan/internal/share/dav"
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
	if _, hasDirect := rawBodies[0]["direct_storage_paths"]; hasDirect {
		t.Fatalf("global 模式应省略 direct_storage_paths: %+v", rawBodies[0])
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
	if _, hasDirect := rawBodies[0]["direct_storage_paths"]; hasDirect {
		t.Fatalf("full 模式应省略 direct_storage_paths: %+v", rawBodies[0])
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

func TestDavRootAndDirectStoragePaths(t *testing.T) {
	ctx := context.Background()
	settingsSvc := newTestSettings(t)

	realStrmDir := filepath.Join(t.TempDir(), "strm")
	if err := os.MkdirAll(filepath.Join(realStrmDir, "云下载"), 0o755); err != nil {
		t.Fatal(err)
	}

	type receivedCall struct {
		body webhookRefreshPayload
		raw  map[string]any
	}
	var mu sync.Mutex
	var storagesResp []Storage
	var calls []receivedCall

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case webhookStoragesPath:
			mu.Lock()
			data := append([]Storage(nil), storagesResp...)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "message": "success", "data": data})
		case webhookRefreshPath:
			bodyBytes, _ := io.ReadAll(r.Body)
			var payload webhookRefreshPayload
			_ = json.Unmarshal(bodyBytes, &payload)
			var raw map[string]any
			_ = json.Unmarshal(bodyBytes, &raw)
			mu.Lock()
			calls = append(calls, receivedCall{body: payload, raw: raw})
			mu.Unlock()
			_, _ = io.WriteString(w, `{"code":0,"message":"success","data":{"accepted":true,"blocked":false,"message":"ok"}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	var accounts []*domain.Account
	svc := New(Options{
		Settings: settingsSvc,
		StrmDir:  realStrmDir,
		ListAccounts: func(context.Context) ([]*domain.Account, error) {
			return accounts, nil
		},
	})
	st, err := svc.Replace(ctx, []UpdateRequest{{Name: "观影", ServerURL: upstream.URL, Token: "gy_whk_dav"}})
	if err != nil {
		t.Fatal(err)
	}
	cfgID := st.Items[0].ID

	reset := func(storages []Storage, accs []*domain.Account) {
		mu.Lock()
		storagesResp = storages
		calls = nil
		mu.Unlock()
		accounts = accs
	}

	for _, mountPath := range []string{"/dav", "/prefix/dav"} {
		t.Run("WebDAV 根挂载 "+mountPath+" 同名存储源补充账号前缀", func(t *testing.T) {
			reset(
				[]Storage{{ID: 12, Name: "115strm", Type: "webdav", MountPath: mountPath}},
				[]*domain.Account{
					{ID: 1, Name: "115", DriverType: "115_open", IsActive: true, Config: `{}`},
					{ID: 2, Name: "115strm", DriverType: "localfs", IsActive: true, Config: fmt.Sprintf(`{"root_path":%q}`, realStrmDir)},
					{ID: 3, Name: "movie-only", DriverType: "localfs", IsActive: true, Config: fmt.Sprintf(`{"root_path":%q}`, filepath.Join(realStrmDir, "云下载"))},
				},
			)

			res, err := svc.Refresh(ctx, RefreshRequest{
				ConfigID:    cfgID,
				Mode:        ModeStorage,
				StorageID:   12,
				ScanMode:    ScanModeIncremental,
				HasUpstream: true,
				Changes: []PathChange{
					{RelPath: "云下载/沙丘2 (2024)/沙丘2.strm", TaskRelDir: "云下载", UpdateType: "Created"},
					{RelPath: "云下载/沙丘2 (2024)/movie.nfo", TaskRelDir: "云下载", UpdateType: "Modified"},
					{RelPath: "云下载/flat.strm", TaskRelDir: "云下载", UpdateType: "Created"},
					{RelPath: "云下载/旧片/old.strm", TaskRelDir: "云下载", UpdateType: "Deleted"},
					{RelPath: "云下载", TaskRelDir: "云下载", UpdateType: "Modified", IsDir: true},
				},
			})
			if err != nil {
				t.Fatalf("Refresh 失败: %v", err)
			}
			wantPaths := []string{"/115strm/云下载/flat.strm", "/115strm/云下载/旧片", "/115strm/云下载/沙丘2 (2024)"}
			mu.Lock()
			defer mu.Unlock()
			if res.Mode != "path" || len(calls) != 1 || !slices.Equal(calls[0].body.Paths, wantPaths) {
				t.Fatalf("路径换算异常: res=%+v calls=%+v want=%v", res, calls, wantPaths)
			}
			if calls[0].body.DirectStoragePaths == nil || !*calls[0].body.DirectStoragePaths {
				t.Fatalf("应设置 direct_storage_paths=true: raw=%+v", calls[0].raw)
			}
		})
	}

	t.Run("WebDAV 根挂载仅命中子目录 localfs 账号时保留平铺文件并跳过越界", func(t *testing.T) {
		reset(
			[]Storage{{ID: 13, Name: "115strm", Type: "webdav", MountPath: "/dav"}},
			[]*domain.Account{
				{ID: 2, Name: "movie-only", DriverType: "localfs", IsActive: true, Config: fmt.Sprintf(`{"root_path":%q}`, filepath.Join(realStrmDir, "云下载"))},
			},
		)

		res, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   13,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes: []PathChange{
				{RelPath: "云下载/flat.strm", TaskRelDir: "云下载", UpdateType: "Created"},
				{RelPath: "云下载/沙丘2 (2024)/沙丘2.strm", TaskRelDir: "云下载", UpdateType: "Created"},
				{RelPath: "剧集/三体/S01E01.strm", TaskRelDir: "剧集", UpdateType: "Created"},
			},
		})
		if err != nil {
			t.Fatalf("Refresh 失败: %v", err)
		}
		wantPaths := []string{"/movie-only/flat.strm", "/movie-only/沙丘2 (2024)"}
		mu.Lock()
		defer mu.Unlock()
		if res.Mode != "path" || len(calls) != 1 || !slices.Equal(calls[0].body.Paths, wantPaths) {
			t.Fatalf("子目录账号路径换算异常: res=%+v calls=%+v want=%v", res, calls, wantPaths)
		}
		if calls[0].body.DirectStoragePaths == nil || !*calls[0].body.DirectStoragePaths {
			t.Fatalf("应设置 direct_storage_paths=true: raw=%+v", calls[0].raw)
		}
	})

	t.Run("WebDAV 非 localfs 账号 /dav/115 不应落入 Priority 3 按名称剥离前缀", func(t *testing.T) {
		reset(
			[]Storage{{ID: 14, Name: "115strm", Type: "webdav", MountPath: "/dav/115"}},
			[]*domain.Account{
				{ID: 1, Name: "115", DriverType: "115_open", IsActive: true, Config: `{}`},
				{ID: 2, Name: "115strm", DriverType: "localfs", IsActive: true, Config: fmt.Sprintf(`{"root_path":%q}`, filepath.Join(realStrmDir, "云下载"))},
			},
		)

		res, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   14,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes: []PathChange{
				{RelPath: "云下载/沙丘2 (2024)/沙丘2.strm", TaskRelDir: "云下载", UpdateType: "Created"},
			},
		})
		if err != nil {
			t.Fatalf("Refresh 失败: %v", err)
		}
		wantPaths := []string{"/云下载/沙丘2 (2024)"}
		mu.Lock()
		defer mu.Unlock()
		if res.Mode != "path" || len(calls) != 1 || !slices.Equal(calls[0].body.Paths, wantPaths) {
			t.Fatalf("非 localfs WebDAV 账号不应走 Priority 3 剥离前缀: res=%+v calls=%+v want=%v", res, calls, wantPaths)
		}
		if calls[0].body.DirectStoragePaths == nil || !*calls[0].body.DirectStoragePaths {
			t.Fatalf("应设置 direct_storage_paths=true: raw=%+v", calls[0].raw)
		}
	})

	t.Run("非 WebDAV 空 mount_path 存储源发送 direct_storage_paths=false", func(t *testing.T) {
		reset(
			[]Storage{{ID: 15, Name: "MyOpenList", Type: "openlist", MountPath: ""}},
			[]*domain.Account{
				{ID: 2, Name: "115strm", DriverType: "localfs", IsActive: true, Config: fmt.Sprintf(`{"root_path":%q}`, realStrmDir)},
			},
		)

		res, err := svc.Refresh(ctx, RefreshRequest{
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
			t.Fatalf("Refresh 失败: %v", err)
		}
		wantPaths := []string{"/云下载/黑客帝国"}
		mu.Lock()
		defer mu.Unlock()
		if res.Mode != "path" || len(calls) != 1 || !slices.Equal(calls[0].body.Paths, wantPaths) {
			t.Fatalf("openlist 回退路径异常: res=%+v calls=%+v want=%v", res, calls, wantPaths)
		}
		rawVal, exists := calls[0].raw["direct_storage_paths"]
		if !exists || rawVal != false {
			t.Fatalf("应显式发送 direct_storage_paths=false: raw=%+v", calls[0].raw)
		}
	})

	t.Run("显式路径刷新按模式设置 direct_storage_paths", func(t *testing.T) {
		reset(nil, nil)
		if _, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:  cfgID,
			Mode:      ModeStorage,
			StorageID: 15,
			Paths:     []string{"/115strm/云下载/电影"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID: cfgID,
			Mode:     ModeGlobal,
			Paths:    []string{"/115strm/云下载/电影"},
		}); err != nil {
			t.Fatal(err)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(calls) != 2 {
			t.Fatalf("应发送 2 次请求: %+v", calls)
		}
		if v, ok := calls[0].raw["direct_storage_paths"]; !ok || v != true {
			t.Fatalf("指定存储源显式路径应设置 direct_storage_paths=true: %+v", calls[0].raw)
		}
		if _, ok := calls[1].raw["direct_storage_paths"]; ok {
			t.Fatalf("全局模式显式路径应省略 direct_storage_paths: %+v", calls[1].raw)
		}
	})
}

type stubConfigRepo struct {
	domain.ConfigRepository
	mu     sync.RWMutex
	values map[string]string
	err    error
}

func (r *stubConfigRepo) Get(_ context.Context, key string) (string, bool, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.err != nil {
		return "", false, r.err
	}
	v, ok := r.values[key]
	return v, ok, nil
}

func TestIncrementalReviewIssueFixes(t *testing.T) {
	ctx := context.Background()
	settingsSvc := newTestSettings(t)

	baseTmp := t.TempDir()
	realStrmDir := filepath.Join(baseTmp, "strm")
	for _, sub := range []string{"115", "quark", "云下载/电影"} {
		if err := os.MkdirAll(filepath.Join(realStrmDir, sub), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	type receivedCall struct {
		body webhookRefreshPayload
		raw  map[string]any
	}
	var mu sync.Mutex
	var storagesResp []Storage
	var calls []receivedCall

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case webhookStoragesPath:
			mu.Lock()
			data := append([]Storage(nil), storagesResp...)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "message": "success", "data": data})
		case webhookRefreshPath:
			bodyBytes, _ := io.ReadAll(r.Body)
			var payload webhookRefreshPayload
			_ = json.Unmarshal(bodyBytes, &payload)
			var raw map[string]any
			_ = json.Unmarshal(bodyBytes, &raw)
			mu.Lock()
			calls = append(calls, receivedCall{body: payload, raw: raw})
			mu.Unlock()
			_, _ = io.WriteString(w, `{"code":0,"message":"success","data":{"accepted":true,"blocked":false,"message":"ok"}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	var accounts []*domain.Account
	cfgRepo := &stubConfigRepo{values: map[string]string{}}
	svc := New(Options{
		Settings: settingsSvc,
		Configs:  cfgRepo,
		StrmDir:  realStrmDir,
		ListAccounts: func(context.Context) ([]*domain.Account, error) {
			return accounts, nil
		},
	})
	st, err := svc.Replace(ctx, []UpdateRequest{{Name: "观影", ServerURL: upstream.URL, Token: "gy_whk_fix"}})
	if err != nil {
		t.Fatal(err)
	}
	cfgID := st.Items[0].ID

	reset := func(storages []Storage, accs []*domain.Account, exposedVal string, hasExposed bool, cfgErr error) {
		mu.Lock()
		storagesResp = storages
		calls = nil
		mu.Unlock()
		accounts = accs
		cfgRepo.mu.Lock()
		cfgRepo.err = cfgErr
		if hasExposed {
			cfgRepo.values[dav.ConfigWebDAVExposedAccounts] = exposedVal
		} else {
			delete(cfgRepo.values, dav.ConfigWebDAVExposedAccounts)
		}
		cfgRepo.mu.Unlock()
	}

	t.Run("Issue #1: /dav 根挂载按变动动态匹配多个兄弟 localfs 账号", func(t *testing.T) {
		reset(
			[]Storage{{ID: 21, Name: "LitePanWebDAV", Type: "webdav", MountPath: "/dav"}},
			[]*domain.Account{
				{ID: 1, Name: "115strm", DriverType: "localfs", IsActive: true, Config: fmt.Sprintf(`{"root_path":%q}`, filepath.Join(realStrmDir, "115"))},
				{ID: 2, Name: "quarkstrm", DriverType: "localfs", IsActive: true, Config: fmt.Sprintf(`{"root_path":%q}`, filepath.Join(realStrmDir, "quark"))},
			},
			"", false, nil,
		)

		res, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   21,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes: []PathChange{
				{RelPath: "115/沙丘2/沙丘2.strm", TaskRelDir: "115", UpdateType: "Created"},
				{RelPath: "quark/三体/S01E01.strm", TaskRelDir: "quark", UpdateType: "Created"},
				{RelPath: "other/ignored.strm", TaskRelDir: "other", UpdateType: "Created"},
			},
		})
		if err != nil {
			t.Fatalf("Refresh 失败: %v", err)
		}
		wantPaths := []string{"/115strm/沙丘2", "/quarkstrm/三体"}
		mu.Lock()
		defer mu.Unlock()
		if res.Mode != "path" || len(calls) != 1 || !slices.Equal(calls[0].body.Paths, wantPaths) {
			t.Fatalf("兄弟账号解析异常: res=%+v calls=%+v want=%v", res, calls, wantPaths)
		}
		if calls[0].body.DirectStoragePaths == nil || !*calls[0].body.DirectStoragePaths {
			t.Fatalf("应设置 direct_storage_paths=true: %+v", calls[0].raw)
		}
	})

	t.Run("Issue #1: /dav 宽泛父目录账号不劫持同名子目录账号，无同名时选最长 rootAbs", func(t *testing.T) {
		accs := []*domain.Account{
			{ID: 1, Name: "host-data", DriverType: "localfs", IsActive: true, Config: fmt.Sprintf(`{"root_path":%q}`, baseTmp)},
			{ID: 2, Name: "115strm", DriverType: "localfs", IsActive: true, Config: fmt.Sprintf(`{"root_path":%q}`, filepath.Join(realStrmDir, "115"))},
		}

		reset([]Storage{{ID: 22, Name: "115strm", Type: "webdav", MountPath: "/dav"}}, accs, "", false, nil)
		if _, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   22,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes:     []PathChange{{RelPath: "115/电影A/a.strm", TaskRelDir: "115", UpdateType: "Created"}},
		}); err != nil {
			t.Fatalf("Refresh 失败: %v", err)
		}
		mu.Lock()
		if len(calls) != 1 || !slices.Equal(calls[0].body.Paths, []string{"/115strm/电影A"}) {
			mu.Unlock()
			t.Fatalf("同名账号应优先于宽泛父目录账号: %+v", calls)
		}
		mu.Unlock()

		reset([]Storage{{ID: 23, Name: "unrelated", Type: "webdav", MountPath: "/dav"}}, accs, "", false, nil)
		if _, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   23,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes:     []PathChange{{RelPath: "115/电影A/a.strm", TaskRelDir: "115", UpdateType: "Created"}},
		}); err != nil {
			t.Fatalf("Refresh 失败: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(calls) != 1 || !slices.Equal(calls[0].body.Paths, []string{"/115strm/电影A"}) {
			t.Fatalf("无同名匹配时应优先最长 rootAbs: %+v", calls)
		}
	})

	t.Run("Issue #2: /dav 过滤非删除 isRoot 事件并守住 mappedTaskRoot 下界", func(t *testing.T) {
		reset(
			[]Storage{{ID: 24, Name: "LitePanDAV", Type: "webdav", MountPath: "/dav"}},
			[]*domain.Account{
				{ID: 2, Name: "movie-only", DriverType: "localfs", IsActive: true, Config: fmt.Sprintf(`{"root_path":%q}`, filepath.Join(realStrmDir, "云下载", "电影"))},
			},
			"", false, nil,
		)

		res, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   24,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes: []PathChange{
				{RelPath: "云下载/电影", TaskRelDir: "", UpdateType: "Modified", IsDir: true},
				{RelPath: "云下载/电影", TaskRelDir: "云下载", UpdateType: "Created", IsDir: true},
				{RelPath: "云下载/电影/flat-empty-task.strm", TaskRelDir: "", UpdateType: "Created"},
				{RelPath: "云下载/电影/flat-above-root.strm", TaskRelDir: "云下载", UpdateType: "Created"},
				{RelPath: "云下载/电影/沙丘2/沙丘2.strm", TaskRelDir: "", UpdateType: "Created"},
			},
		})
		if err != nil {
			t.Fatalf("Refresh 失败: %v", err)
		}
		wantPaths := []string{"/movie-only/flat-above-root.strm", "/movie-only/flat-empty-task.strm", "/movie-only/沙丘2"}
		mu.Lock()
		if res.Mode != "path" || len(calls) != 1 || !slices.Equal(calls[0].body.Paths, wantPaths) {
			mu.Unlock()
			t.Fatalf("isRoot 过滤或 mappedTaskRoot 下界异常: res=%+v calls=%+v want=%v", res, calls, wantPaths)
		}
		calls = nil
		mu.Unlock()

		// 整个账号根目录被删除时保留 /movie-only
		resDel, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   24,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes: []PathChange{
				{RelPath: "云下载/电影", TaskRelDir: "", UpdateType: "Deleted", IsDir: true},
			},
		})
		if err != nil {
			t.Fatalf("Refresh 删除根失败: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if resDel.Mode != "path" || len(calls) != 1 || !slices.Equal(calls[0].body.Paths, []string{"/movie-only"}) {
			t.Fatalf("删除账号根目录应保留 /movie-only: res=%+v calls=%+v", resDel, calls)
		}
	})

	t.Run("Issue #2: mapChangeWithRules 空 relPrefix 且空 taskRelDir 保留 target 为下界", func(t *testing.T) {
		rules := parseStrmPathMaps("/115strm", realStrmDir)
		p, root, ok := mapChangeWithRules("flat.strm", "", rules)
		if !ok || p != "/115strm/flat.strm" || root != "/115strm" {
			t.Fatalf("mapChangeWithRules = (%q, %q, %v), want (/115strm/flat.strm, /115strm, true)", p, root, ok)
		}
		got := consolidatePaths([]mappedChange{{path: p, updateType: "Created", mappedTaskRoot: root}})
		if !slices.Equal(got, []string{"/115strm/flat.strm"}) {
			t.Fatalf("平铺文件不应折叠为 /115strm: got=%v", got)
		}
	})

	t.Run("Issue #3: 同名非 WebDAV 存储源在 accRoot==strmDir 或包含 strmDir 时发送 direct_storage_paths=false", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			accRoot string
		}{
			{"accRoot_equals_strmDir", realStrmDir},
			{"accRoot_contains_strmDir", baseTmp},
		} {
			t.Run(tc.name, func(t *testing.T) {
				reset(
					[]Storage{{ID: 25, Name: "115strm", Type: "openlist", MountPath: ""}},
					[]*domain.Account{
						{ID: 1, Name: "115strm", DriverType: "localfs", IsActive: true, Config: fmt.Sprintf(`{"root_path":%q}`, tc.accRoot)},
					},
					"", false, nil,
				)

				res, err := svc.Refresh(ctx, RefreshRequest{
					ConfigID:    cfgID,
					Mode:        ModeStorage,
					StorageID:   25,
					ScanMode:    ScanModeIncremental,
					HasUpstream: true,
					Changes:     []PathChange{{RelPath: "云下载/黑客帝国/matrix.strm", TaskRelDir: "云下载", UpdateType: "Created"}},
				})
				if err != nil {
					t.Fatalf("Refresh 失败: %v", err)
				}
				mu.Lock()
				defer mu.Unlock()
				if res.Mode != "path" || len(calls) != 1 || !slices.Equal(calls[0].body.Paths, []string{"/云下载/黑客帝国"}) {
					t.Fatalf("路径异常: res=%+v calls=%+v", res, calls)
				}
				if rawVal, exists := calls[0].raw["direct_storage_paths"]; !exists || rawVal != false {
					t.Fatalf("应显式发送 direct_storage_paths=false: raw=%+v", calls[0].raw)
				}
			})
		}
	})

	t.Run("Issue #3: Priority 4 仅在实际剥离尾段时设置 direct_storage_paths=true", func(t *testing.T) {
		reset(
			[]Storage{
				{ID: 26, Name: "外部网盘剥离", Type: "webdav", MountPath: "/remote/share/云下载"},
				{ID: 27, Name: "外部网盘未剥离", Type: "webdav", MountPath: "/remote/other"},
			},
			nil, "", false, nil,
		)

		if _, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   26,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes:     []PathChange{{RelPath: "云下载/黑客帝国/matrix.strm", TaskRelDir: "云下载", UpdateType: "Created"}},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   27,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes:     []PathChange{{RelPath: "云下载/黑客帝国/matrix.strm", TaskRelDir: "云下载", UpdateType: "Created"}},
		}); err != nil {
			t.Fatal(err)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(calls) != 2 {
			t.Fatalf("应发送 2 次请求: %+v", calls)
		}
		if !slices.Equal(calls[0].body.Paths, []string{"/黑客帝国"}) || calls[0].raw["direct_storage_paths"] != true {
			t.Fatalf("剥离成功应设 direct_storage_paths=true: %+v", calls[0])
		}
		if !slices.Equal(calls[1].body.Paths, []string{"/云下载/黑客帝国"}) || calls[1].raw["direct_storage_paths"] != false {
			t.Fatalf("未剥离应设 direct_storage_paths=false: %+v", calls[1])
		}
	})

	t.Run("Issue #4b: /dav 与 /dav/<account> 过滤未暴露账号并传播配置读取错误", func(t *testing.T) {
		accs := []*domain.Account{
			{ID: 1, Name: "115", DriverType: "115_open", IsActive: true, Config: `{}`},
			{ID: 2, Name: "115strm", DriverType: "localfs", IsActive: true, Config: fmt.Sprintf(`{"root_path":%q}`, realStrmDir)},
			{ID: 3, Name: "movie-only", DriverType: "localfs", IsActive: true, Config: fmt.Sprintf(`{"root_path":%q}`, filepath.Join(realStrmDir, "云下载"))},
		}

		// 仅暴露 movie-only (ID=3)，/dav 应跳过被隐藏的 115strm 而匹配 movie-only
		reset([]Storage{{ID: 28, Name: "115strm", Type: "webdav", MountPath: "/dav"}}, accs, "[3]", true, nil)
		res, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   28,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes:     []PathChange{{RelPath: "云下载/沙丘2/沙丘2.strm", TaskRelDir: "云下载", UpdateType: "Created"}},
		})
		if err != nil {
			t.Fatalf("Refresh 失败: %v", err)
		}
		mu.Lock()
		if res.Mode != "path" || len(calls) != 1 || !slices.Equal(calls[0].body.Paths, []string{"/movie-only/沙丘2"}) {
			mu.Unlock()
			t.Fatalf("应过滤隐藏账号 115strm 并使用暴露的 movie-only: res=%+v calls=%+v", res, calls)
		}
		mu.Unlock()

		// 隐藏所有 localfs 账号，/dav 应跳过通知
		reset([]Storage{{ID: 28, Name: "115strm", Type: "webdav", MountPath: "/dav"}}, accs, "[1]", true, nil)
		resSkip, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   28,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes:     []PathChange{{RelPath: "云下载/沙丘2/沙丘2.strm", TaskRelDir: "云下载", UpdateType: "Created"}},
		})
		if err != nil || resSkip.Mode != "skipped" {
			t.Fatalf("所有 localfs 账号隐藏时应跳过: res=%+v err=%v", resSkip, err)
		}
		mu.Lock()
		if len(calls) != 0 {
			mu.Unlock()
			t.Fatalf("跳过时不应发送请求: %+v", calls)
		}
		mu.Unlock()

		// /dav/movie-only 中 movie-only 被隐藏，不应按 movie-only 剥离 云下载
		reset([]Storage{{ID: 29, Name: "movie-only", Type: "webdav", MountPath: "/dav/movie-only"}}, accs, "[1]", true, nil)
		if _, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   29,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes:     []PathChange{{RelPath: "云下载/沙丘2/沙丘2.strm", TaskRelDir: "云下载", UpdateType: "Created"}},
		}); err != nil {
			t.Fatalf("Refresh 失败: %v", err)
		}
		mu.Lock()
		if len(calls) != 1 || !slices.Equal(calls[0].body.Paths, []string{"/云下载/沙丘2"}) {
			mu.Unlock()
			t.Fatalf("被隐藏的 /dav/movie-only 不应按 localfs 剥离前缀: %+v", calls)
		}
		mu.Unlock()

		// Configs.Get 返回 DB 错误时必须直接返回错误，不猜测账号也不发 webhook
		dbErr := errors.New("config db failed")
		reset([]Storage{{ID: 28, Name: "115strm", Type: "webdav", MountPath: "/dav"}}, accs, "", false, dbErr)
		if _, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   28,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes:     []PathChange{{RelPath: "云下载/沙丘2/沙丘2.strm", TaskRelDir: "云下载", UpdateType: "Created"}},
		}); !errors.Is(err, dbErr) {
			t.Fatalf("Configs.Get 失败应返回原错误: got=%v", err)
		}
		mu.Lock()
		if len(calls) != 0 {
			mu.Unlock()
			t.Fatalf("DB 失败时不应发送 webhook: %+v", calls)
		}
		mu.Unlock()

		// webdav_exposed_accounts 为非法 JSON 时同样返回错误
		reset([]Storage{{ID: 28, Name: "115strm", Type: "webdav", MountPath: "/dav"}}, accs, "not-json", true, nil)
		if _, err := svc.Refresh(ctx, RefreshRequest{
			ConfigID:    cfgID,
			Mode:        ModeStorage,
			StorageID:   28,
			ScanMode:    ScanModeIncremental,
			HasUpstream: true,
			Changes:     []PathChange{{RelPath: "云下载/沙丘2/沙丘2.strm", TaskRelDir: "云下载", UpdateType: "Created"}},
		}); err == nil || !strings.Contains(err.Error(), "invalid webdav_exposed_accounts") {
			t.Fatalf("非法 JSON 应返回错误: got=%v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(calls) != 0 {
			t.Fatalf("配置损坏时不应发送 webhook: %+v", calls)
		}
	})
}
