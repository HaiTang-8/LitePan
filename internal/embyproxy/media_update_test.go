package embyproxy

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestListLibrariesExtractsLocationsFromEmbyAndJellyfin(t *testing.T) {
	t.Run("emby selectable subfolders", func(t *testing.T) {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/Library/SelectableMediaFolders" {
				_, _ = io.WriteString(w, `[{"Id":"1","Name":"电影","SubFolders":[{"Path":"/media/strm/电影"}]}]`)
				return
			}
			http.NotFound(w, r)
		}))
		defer upstream.Close()
		svc := testEmbyProxyService(t, upstream.URL)
		libs, err := svc.ListLibraries(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(libs) != 1 || len(libs[0].Locations) != 1 || libs[0].Locations[0] != "/media/strm/电影" {
			t.Fatalf("Emby Locations 解析异常: %+v", libs)
		}
	})

	t.Run("emby selectable without paths falls back to virtual folders", func(t *testing.T) {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/Library/SelectableMediaFolders":
				_, _ = io.WriteString(w, `[{"Id":"1","Name":"电影"}]`)
			case "/Library/VirtualFolders":
				_, _ = io.WriteString(w, `[{"ItemId":"1","Name":"电影","Locations":["/media/strm/电影"]}]`)
			default:
				http.NotFound(w, r)
			}
		}))
		defer upstream.Close()
		svc := testEmbyProxyService(t, upstream.URL)
		libs, err := svc.ListLibraries(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(libs) != 1 || len(libs[0].Locations) != 1 || libs[0].Locations[0] != "/media/strm/电影" {
			t.Fatalf("补齐 VirtualFolders Locations 失败: %+v", libs)
		}
	})

	t.Run("jellyfin virtual folders", func(t *testing.T) {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/Library/SelectableMediaFolders":
				http.NotFound(w, r)
			case "/Library/VirtualFolders":
				_, _ = io.WriteString(w, `[{"ItemId":"jf-1","Name":"剧集","Locations":["/jf/strm/剧集"]}]`)
			default:
				http.NotFound(w, r)
			}
		}))
		defer upstream.Close()
		svc := testEmbyProxyService(t, upstream.URL)
		libs, err := svc.ListLibraries(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(libs) != 1 || len(libs[0].Locations) != 1 || libs[0].Locations[0] != "/jf/strm/剧集" {
			t.Fatalf("Jellyfin Locations 解析异常: %+v", libs)
		}
	})
}

func TestRefreshIncrementalMappingConsolidationAndFlatFiles(t *testing.T) {
	var received []MediaUpdateItem
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/Library/SelectableMediaFolders":
			_, _ = io.WriteString(w, `[
				{"Id":"lib-movie","Name":"电影","SubFolders":[{"Path":"/media/strm/电影"}]},
				{"Id":"lib-tv","Name":"剧集","SubFolders":[{"Path":"/media/strm/剧集"}]}
			]`)
		case r.URL.Path == "/Library/Media/Updated" && r.Method == http.MethodPost:
			var payload mediaUpdatedPayload
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				t.Errorf("解码请求失败: %v", err)
			}
			received = append(received, payload.Updates...)
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	svc := testEmbyProxyService(t, upstream.URL)
	svc.strmDir = "/app/strm"
	if _, err := svc.Replace(context.Background(), false, []UpdateRequest{{
		Name:         "主 Emby",
		EmbyURL:      upstream.URL,
		APIKey:       "test-key",
		StrmPathMaps: "/media/strm",
	}}); err != nil {
		t.Fatal(err)
	}

	res, err := svc.RefreshLibrary(context.Background(), RefreshRequest{
		Mode:        "global",
		ScanMode:    ScanModeIncremental,
		HasUpstream: true,
		Changes: []MediaPathChange{
			// 同一电影子目录下多文件，应归并到子目录
			{RelPath: "电影/沙丘2 (2024)/沙丘2.strm", TaskRelDir: "电影", UpdateType: "Created"},
			{RelPath: "电影/沙丘2 (2024)/movie.nfo", TaskRelDir: "电影", UpdateType: "Modified"},
			{RelPath: "电影/沙丘2 (2024)/poster.jpg", TaskRelDir: "电影", UpdateType: "Created"},
			// 平铺在媒体库根目录下的文件，绝不能归并成 /media/strm/电影
			{RelPath: "电影/平铺电影.strm", TaskRelDir: "电影", UpdateType: "Created"},
			// 被删除的子目录和存活父目录
			{RelPath: "剧集/三体/Season 2", TaskRelDir: "剧集", UpdateType: "Deleted", IsDir: true},
			{RelPath: "剧集/三体", TaskRelDir: "剧集", UpdateType: "Modified", IsDir: true},
		},
	})
	if err != nil {
		t.Fatalf("增量刷新失败: %v", err)
	}
	if res.Mode != "path" || res.PathsCount != 4 {
		t.Fatalf("增量结果异常: %+v", res)
	}
	want := map[string]string{
		"/media/strm/电影/沙丘2 (2024)": "Created",
		"/media/strm/电影/平铺电影.strm":  "Created",
		"/media/strm/剧集/三体/Season 2": "Deleted",
		"/media/strm/剧集/三体":          "Modified",
	}
	if len(received) != len(want) {
		t.Fatalf("发送路径数量不符: got=%+v want=%+v", received, want)
	}
	for _, item := range received {
		if want[item.Path] != item.UpdateType {
			t.Fatalf("路径或类型不符: got=%+v want=%+v", item, want)
		}
	}
}

func TestRefreshIncrementalAutoInferAndLibraryFilter(t *testing.T) {
	var received []MediaUpdateItem
	var fullRefreshed bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/Library/SelectableMediaFolders":
			http.NotFound(w, r)
		case r.URL.Path == "/Library/VirtualFolders":
			_, _ = io.WriteString(w, `[
				{"ItemId":"lib-movie","Name":"电影","Locations":["D:\\Media\\电影"]},
				{"ItemId":"lib-tv","Name":"剧集","Locations":["D:\\Media\\剧集"]}
			]`)
		case r.URL.Path == "/emby/Library/Media/Updated" && r.Method == http.MethodPost:
			var payload mediaUpdatedPayload
			_ = json.NewDecoder(r.Body).Decode(&payload)
			received = append(received, payload.Updates...)
			w.WriteHeader(http.StatusNoContent)
		case strings.Contains(r.URL.Path, "/Refresh"):
			fullRefreshed = true
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	svc := testEmbyProxyService(t, upstream.URL)
	svc.strmDir = "/app/strm"

	// 留空 strm_path_maps，通过 TaskRelDir 尾缀自动推断 Windows 路径，同时验证 /Library/Media/Updated 404 时回退 /emby/...
	res, err := svc.RefreshLibrary(context.Background(), RefreshRequest{
		Mode:        "library",
		LibraryID:   "lib-movie",
		ScanMode:    ScanModeIncremental,
		HasUpstream: true,
		Changes: []MediaPathChange{
			{RelPath: "电影/流浪地球/流浪地球.strm", TaskRelDir: "电影", UpdateType: "Created"},
			{RelPath: "剧集/三体/S01E01.strm", TaskRelDir: "剧集", UpdateType: "Created"},
		},
	})
	if err != nil {
		t.Fatalf("自动推断增量刷新失败: %v", err)
	}
	if res.Mode != "path" || res.LibraryID != "lib-movie" || len(received) != 1 || received[0].Path != `D:\Media\电影\流浪地球` {
		t.Fatalf("自动推断或库过滤异常: res=%+v received=%+v", res, received)
	}

	// 仅剧集变动但目标选电影库：应跳过而不是误触发电影库全量扫描
	received = nil
	skipRes, err := svc.RefreshLibrary(context.Background(), RefreshRequest{
		Mode:        "library",
		LibraryID:   "lib-movie",
		ScanMode:    ScanModeIncremental,
		HasUpstream: true,
		Changes: []MediaPathChange{
			{RelPath: "剧集/三体/S01E02.strm", TaskRelDir: "剧集", UpdateType: "Created"},
		},
	})
	if err != nil {
		t.Fatalf("不涉及所选库时不应报错: %v", err)
	}
	if skipRes.Mode != "skipped" || fullRefreshed || len(received) != 0 {
		t.Fatalf("不涉及所选库应跳过: res=%+v fullRefreshed=%v received=%+v", skipRes, fullRefreshed, received)
	}
}

func TestRefreshIncrementalSkipFallbackAndBatching(t *testing.T) {
	var batches int
	var globalCalled bool
	var libCalled bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/Library/SelectableMediaFolders":
			_, _ = io.WriteString(w, `[{"Id":"lib-1","Name":"电影","SubFolders":[{"Path":"/media/movies"}]}]`)
		case r.URL.Path == "/Library/Media/Updated" && r.Method == http.MethodPost:
			batches++
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Items/lib-1/Refresh" && r.Method == http.MethodPost:
			libCalled = true
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Library/Refresh" && r.Method == http.MethodPost:
			globalCalled = true
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	svc := testEmbyProxyService(t, upstream.URL)
	if _, err := svc.Replace(context.Background(), false, []UpdateRequest{{
		Name:         "主 Emby",
		EmbyURL:      upstream.URL,
		APIKey:       "test-key",
		StrmPathMaps: "电影=>/media/movies;剧集=>/media/tv",
	}}); err != nil {
		t.Fatal(err)
	}

	// 1. 上游 0 变动直接跳过
	res, err := svc.RefreshLibrary(context.Background(), RefreshRequest{
		Mode:        "global",
		ScanMode:    ScanModeIncremental,
		HasUpstream: true,
	})
	if err != nil || res.Mode != "skipped" || batches != 0 || globalCalled {
		t.Fatalf("0 变动应跳过: res=%+v err=%v", res, err)
	}

	// 2. 120 个变动目录应分 2 批发送（每批最多 100）
	changes := make([]MediaPathChange, 0, 120)
	for i := 0; i < 120; i++ {
		changes = append(changes, MediaPathChange{
			RelPath:    fmt.Sprintf("电影/Movie%03d/movie.strm", i),
			TaskRelDir: "电影",
			UpdateType: "Created",
		})
	}
	res, err = svc.RefreshLibrary(context.Background(), RefreshRequest{
		Mode:        "global",
		ScanMode:    ScanModeIncremental,
		HasUpstream: true,
		Changes:     changes,
	})
	if err != nil || res.Mode != "path" || res.PathsCount != 120 || batches != 2 {
		t.Fatalf("分批发送异常: res=%+v batches=%d err=%v", res, batches, err)
	}

	// 3. 超过 200 阈值自动降级到指定库扫描
	tooMany := make([]MediaPathChange, 0, DefaultIncrementalMaxPaths+5)
	for i := 0; i < DefaultIncrementalMaxPaths+5; i++ {
		tooMany = append(tooMany, MediaPathChange{
			RelPath:    fmt.Sprintf("电影/Bulk%03d/movie.strm", i),
			TaskRelDir: "电影",
			UpdateType: "Created",
		})
	}
	res, err = svc.RefreshLibrary(context.Background(), RefreshRequest{
		Mode:         "library",
		LibraryID:    "lib-1",
		ScanMode:     ScanModeIncremental,
		FallbackMode: FallbackModeScan,
		HasUpstream:  true,
		Changes:      tooMany,
	})
	if err != nil || !res.Fallback || res.Mode != "library" || !libCalled {
		t.Fatalf("超阈值降级失败: res=%+v libCalled=%v err=%v", res, libCalled, err)
	}

	// 4. 无上游步骤且 FallbackModeSkip -> 跳过
	res, err = svc.RefreshLibrary(context.Background(), RefreshRequest{
		Mode:         "global",
		ScanMode:     ScanModeIncremental,
		FallbackMode: FallbackModeSkip,
		HasUpstream:  false,
	})
	if err != nil || res.Mode != "skipped" || !res.Fallback || globalCalled {
		t.Fatalf("无上游 skip 策略异常: res=%+v globalCalled=%v err=%v", res, globalCalled, err)
	}
}

func TestRefreshIncrementalMultiLevelGroupParentChildAndSubLibraryDelete(t *testing.T) {
	var received []MediaUpdateItem
	var globalCalled bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/Library/SelectableMediaFolders":
			_, _ = io.WriteString(w, `[
				{"Id":"lib-parent","Name":"电影总库","SubFolders":[{"Path":"/media/strm/电影"}]},
				{"Id":"lib-child","Name":"华语电影","SubFolders":[{"Path":"/media/strm/电影/华语"}]},
				{"Id":"lib-sub","Name":"影视电影","SubFolders":[{"Path":"/media/strm/影视/电影"}]}
			]`)
		case r.URL.Path == "/Library/Media/Updated" && r.Method == http.MethodPost:
			var payload mediaUpdatedPayload
			_ = json.NewDecoder(r.Body).Decode(&payload)
			received = append(received, payload.Updates...)
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Library/Refresh" && r.Method == http.MethodPost:
			globalCalled = true
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	svc := testEmbyProxyService(t, upstream.URL)
	svc.strmDir = "/app/strm"

	// 1. 多级分组「电影/华语/国产」在父子库共存时，应优先唯一命中中间目录 /media/strm/电影/华语
	res, err := svc.RefreshLibrary(context.Background(), RefreshRequest{
		Mode:        "global",
		ScanMode:    ScanModeIncremental,
		HasUpstream: true,
		Changes: []MediaPathChange{
			{RelPath: "电影/华语/国产/流浪地球/流浪地球.strm", TaskRelDir: "电影/华语/国产", UpdateType: "Created"},
		},
	})
	if err != nil || res.Mode != "path" || len(received) != 1 || received[0].Path != "/media/strm/电影/华语/国产/流浪地球" {
		t.Fatalf("多级分组/父子库推断异常: res=%+v received=%+v err=%v", res, received, err)
	}

	// 2. 单任务分多子库：删除「影视/电影/旧电影」附带父目录「影视/电影」Modified 时，绝不发子库根 Modified
	if _, repErr := svc.Replace(context.Background(), false, []UpdateRequest{{
		Name:         "主 Emby",
		EmbyURL:      upstream.URL,
		APIKey:       "test-key",
		StrmPathMaps: "/media/strm",
	}}); repErr != nil {
		t.Fatal(repErr)
	}
	received = nil
	globalCalled = false
	res, err = svc.RefreshLibrary(context.Background(), RefreshRequest{
		Mode:        "global",
		ScanMode:    ScanModeIncremental,
		HasUpstream: true,
		Changes: []MediaPathChange{
			{RelPath: "影视/电影/旧电影", TaskRelDir: "影视", UpdateType: "Deleted", IsDir: true},
			{RelPath: "影视/电影/旧电影/旧电影.strm", TaskRelDir: "影视", UpdateType: "Deleted", IsDir: false},
			{RelPath: "影视/电影", TaskRelDir: "影视", UpdateType: "Modified", IsDir: true},
		},
	})
	if err != nil || res.Mode != "path" || len(received) != 1 || received[0].Path != "/media/strm/影视/电影/旧电影" || received[0].UpdateType != "Deleted" {
		t.Fatalf("子库根 Modified 拦截或已删目录子项折叠失败: res=%+v received=%+v err=%v", res, received, err)
	}

	// 3. 部分路径未匹配时，FallbackModeScan 应降级而不静默丢弃
	received = nil
	globalCalled = false
	res, err = svc.RefreshLibrary(context.Background(), RefreshRequest{
		Mode:         "global",
		ScanMode:     ScanModeIncremental,
		FallbackMode: FallbackModeScan,
		HasUpstream:  true,
		Changes: []MediaPathChange{
			{RelPath: "电影/华语/片A/片A.strm", TaskRelDir: "电影/华语", UpdateType: "Created"},
			{RelPath: "未映射库/片B/片B.strm", TaskRelDir: "未映射库", UpdateType: "Created"},
		},
	})
	if err != nil || !res.Fallback || !globalCalled || len(received) != 0 {
		t.Fatalf("部分路径未匹配应触发降级扫库: res=%+v globalCalled=%v received=%+v err=%v", res, globalCalled, received, err)
	}
}

func TestRefreshIncrementalRejectsRedirectResponse(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/Library/SelectableMediaFolders":
			_, _ = io.WriteString(w, `[{"Id":"lib-1","Name":"电影","SubFolders":[{"Path":"/media/strm/电影"}]}]`)
		case "/Library/Media/Updated":
			http.Redirect(w, r, "https://emby.example/Library/Media/Updated", http.StatusMovedPermanently)
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	svc := testEmbyProxyService(t, upstream.URL)
	if _, err := svc.Replace(context.Background(), false, []UpdateRequest{{
		Name:         "主 Emby",
		EmbyURL:      upstream.URL,
		APIKey:       "test-key",
		StrmPathMaps: "/media/strm",
	}}); err != nil {
		t.Fatal(err)
	}
	_, err := svc.RefreshLibrary(context.Background(), RefreshRequest{
		Mode:        "global",
		ScanMode:    ScanModeIncremental,
		HasUpstream: true,
		Changes:     []MediaPathChange{{RelPath: "电影/片A/片A.strm", TaskRelDir: "电影", UpdateType: "Created"}},
	})
	if err == nil || !strings.Contains(err.Error(), "重定向") {
		t.Fatalf("3xx 重定向不应视为成功: err=%v", err)
	}
}
