package automation

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"litepan/internal/core/driverexec"
	"litepan/internal/domain"
	"litepan/internal/driver"
	"litepan/internal/embyproxy"
	filesvc "litepan/internal/file"
	"litepan/internal/mediaorganize"
	"litepan/internal/settings"
	"litepan/internal/store"
	"litepan/internal/strm"
)

type incrementalTestDriver struct {
	mu    sync.Mutex
	items map[string][]domain.FileItem
}

func (d *incrementalTestDriver) Config() driver.Config      { return driver.Config{Name: "inc-test"} }
func (d *incrementalTestDriver) GetAddition() any           { return &struct{}{} }
func (d *incrementalTestDriver) Init(context.Context) error { return nil }
func (d *incrementalTestDriver) Drop(context.Context) error { return nil }
func (d *incrementalTestDriver) Ping(context.Context) error { return nil }
func (d *incrementalTestDriver) ListFiles(_ context.Context, parentID string) ([]domain.FileItem, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	list := d.items[parentID]
	out := make([]domain.FileItem, len(list))
	copy(out, list)
	return out, nil
}

type incrementalTestProvider struct{ drv driver.Driver }

func (p incrementalTestProvider) Get(context.Context, int64) (driver.Driver, error) { return p.drv, nil }

type scanningStrmTaskRepo struct {
	*strmTaskRepo
}

func (r *scanningStrmTaskRepo) UpdateScan(_ context.Context, id int64, patch domain.StrmScanPatch) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	task, ok := r.tasks[id]
	if !ok {
		return nil
	}
	if patch.Status != "" {
		task.Status = patch.Status
	}
	if !patch.LastScan.IsZero() {
		task.LastScan = patch.LastScan
	}
	if patch.LastScanStatus != "" {
		task.LastScanStatus = patch.LastScanStatus
	}
	task.ErrorMessage = patch.ErrorMessage
	return nil
}

func TestAutomationIncrementalEmbyRefreshEndToEnd(t *testing.T) {
	var mu sync.Mutex
	var serverAUpdates []embyproxy.MediaUpdateItem
	var serverBUpdates []embyproxy.MediaUpdateItem
	var serverAFull int

	makeServer := func(updates *[]embyproxy.MediaUpdateItem, fullCount *int) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == "/Library/SelectableMediaFolders":
				_, _ = io.WriteString(w, `[{"Id":"lib-m","Name":"电影","SubFolders":[{"Path":"/media/strm/电影"}]}]`)
			case r.URL.Path == "/Library/Media/Updated" && r.Method == http.MethodPost:
				var body struct {
					Updates []embyproxy.MediaUpdateItem `json:"Updates"`
				}
				_ = json.NewDecoder(r.Body).Decode(&body)
				mu.Lock()
				*updates = append(*updates, body.Updates...)
				mu.Unlock()
				w.WriteHeader(http.StatusNoContent)
			case r.URL.Path == "/Library/Refresh" && r.Method == http.MethodPost:
				if fullCount != nil {
					mu.Lock()
					*fullCount++
					mu.Unlock()
				}
				w.WriteHeader(http.StatusNoContent)
			default:
				http.NotFound(w, r)
			}
		}))
	}

	srvA := makeServer(&serverAUpdates, &serverAFull)
	defer srvA.Close()
	srvB := makeServer(&serverBUpdates, nil)
	defer srvB.Close()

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
	settingsSvc, err := settings.New(ctx, repos.Configs)
	if err != nil {
		t.Fatal(err)
	}
	if err := settingsSvc.Update(ctx, map[string]string{
		settings.KeyStrmBaseURL: "http://litepan.test",
		settings.KeyStrmToken:   "tok-inc",
	}); err != nil {
		t.Fatal(err)
	}

	strmDir := t.TempDir()
	embySvc := embyproxy.New(embyproxy.Options{Settings: settingsSvc, StrmDir: strmDir})
	state, err := embySvc.Replace(context.Background(), false, []embyproxy.UpdateRequest{
		{Name: "Emby A", EmbyURL: srvA.URL, APIKey: "key-a", StrmPathMaps: "/media/strm"},
		{Name: "Jellyfin B", EmbyURL: srvB.URL, APIKey: "key-b", StrmPathMaps: "/media/strm"},
	})
	if err != nil {
		t.Fatal(err)
	}
	idA, idB := state.Items[0].ID, state.Items[1].ID

	drv := &incrementalTestDriver{
		items: map[string][]domain.FileItem{
			"library": {{ID: "d1", Name: "沙丘2 (2024)", IsDir: true}},
			"d1":      {{ID: "f1", Name: "沙丘2.mkv", Size: 2048}},
		},
	}
	files := filesvc.NewService(driverexec.New(incrementalTestProvider{drv: drv}, nil), nil, nil, nil, nil, nil)
	taskRepo := &scanningStrmTaskRepo{strmTaskRepo: newStrmTaskRepo(&domain.StrmTask{
		ID:           10,
		Name:         "电影任务",
		AccountID:    1,
		ParentID:     "library",
		OutputFolder: "电影",
		Recursive:    true,
		Status:       domain.StrmStatusActive,
		ScheduleMode: domain.StrmScheduleManual,
		ScanMode:     domain.StrmScanModeIncrementalUpdate,
	})}
	strmSvc := strm.NewService(strm.ServiceOptions{
		Repo:     taskRepo,
		Files:    files,
		Settings: settingsSvc,
		StrmDir:  strmDir,
	})

	rulesRepo := newAutomationRuleRepo(&domain.AutomationRule{
		ID:          1,
		Name:        "增量扫库联动",
		TriggerType: domain.AutomationTriggerDaily,
		Status:      domain.AutomationStatusRunning,
		Actions: mustJSON([]RuleAction{
			{ID: "a1", Type: domain.AutomationActionStrm, Params: map[string]any{"task_id": 10, "run_mode": "full"}},
			{ID: "a2", Type: domain.AutomationActionEmbyRefresh, Params: map[string]any{"emby_id": idA, "mode": "global", "scan_mode": "incremental", "fallback_mode": "scan"}},
			{ID: "a3", Type: domain.AutomationActionEmbyRefresh, Params: map[string]any{"emby_id": idB, "mode": "global", "scan_mode": "incremental", "fallback_mode": "scan"}},
		}),
	})
	runsRepo := &automationRunRepo{}
	svc := New(Options{
		Rules:    rulesRepo,
		Runs:     runsRepo,
		Strm:     strmSvc,
		Organize: mediaorganize.NewService(mediaorganize.ServiceOptions{Repo: newMediaOrganizeTaskRepo()}),
		Emby:     embySvc,
	})

	// 第一次执行：新增「沙丘2」，两个 Emby 实例都应收到增量路径，且不触发全库扫描
	svc.runRule(queuedRun{ruleID: 1, triggerSource: "manual"})
	mu.Lock()
	gotA, gotB, fullA := append([]embyproxy.MediaUpdateItem(nil), serverAUpdates...), append([]embyproxy.MediaUpdateItem(nil), serverBUpdates...), serverAFull
	mu.Unlock()
	if fullA != 0 || len(gotA) != 1 || gotA[0].Path != "/media/strm/电影/沙丘2 (2024)" {
		t.Fatalf("Emby A 首次增量异常: full=%d updates=%+v", fullA, gotA)
	}
	if len(gotB) != 1 || gotB[0].Path != "/media/strm/电影/沙丘2 (2024)" {
		t.Fatalf("Jellyfin B 首次增量异常（多实例不应互抢）: updates=%+v", gotB)
	}

	// 第二次执行：STRM 无任何变动，两个实例都应直接跳过，不再发送请求
	time.Sleep(10 * time.Millisecond)
	svc.runRule(queuedRun{ruleID: 1, triggerSource: "manual"})
	mu.Lock()
	gotA2, gotB2, fullA2 := len(serverAUpdates), len(serverBUpdates), serverAFull
	mu.Unlock()
	if gotA2 != 1 || gotB2 != 1 || fullA2 != 0 {
		t.Fatalf("0 变动二次执行应跳过: A=%d B=%d full=%d", gotA2, gotB2, fullA2)
	}

	// 验证校验逻辑拒绝非法 scan_mode / fallback_mode
	val, err := svc.ValidateRule(context.Background(), []RuleAction{
		{Type: domain.AutomationActionEmbyRefresh, Params: map[string]any{"emby_id": idA, "mode": "global", "scan_mode": "bad"}},
		{Type: domain.AutomationActionEmbyRefresh, Params: map[string]any{"emby_id": idA, "mode": "global", "scan_mode": "incremental", "fallback_mode": "bad"}},
	})
	if err != nil || val.OK || len(val.Issues) != 2 {
		t.Fatalf("非法增量参数应被校验拦截: val=%+v err=%v", val, err)
	}
}
