package automation

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"litepan/internal/core/driverexec"
	"litepan/internal/domain"
	filesvc "litepan/internal/file"
	"litepan/internal/guanying"
	"litepan/internal/mediaorganize"
	"litepan/internal/settings"
	"litepan/internal/store"
	"litepan/internal/strm"
)

func TestAutomationIncrementalGuanyingRefreshEndToEnd(t *testing.T) {
	var mu sync.Mutex
	type refreshCall struct {
		source    string
		storageID int64
		paths     []string
	}
	var callsA, callsB []refreshCall
	blockFullA := false

	makeServer := func(calls *[]refreshCall, blockFull *bool) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == "/api/v1/webhooks/storages" && r.Method == http.MethodGet:
				_, _ = io.WriteString(w, `{"code":0,"message":"success","data":[{"id":11,"name":"115strm","type":"webdav","mount_path":"/dav/115strm"}]}`)
			case r.URL.Path == "/api/v1/webhooks/refresh" && r.Method == http.MethodPost:
				var body struct {
					StorageID int64    `json:"storage_id"`
					Paths     []string `json:"paths"`
				}
				_ = json.NewDecoder(r.Body).Decode(&body)
				mu.Lock()
				*calls = append(*calls, refreshCall{
					source:    r.Header.Get("X-Webhook-Source"),
					storageID: body.StorageID,
					paths:     body.Paths,
				})
				shouldBlock := blockFull != nil && *blockFull && len(body.Paths) == 0
				mu.Unlock()
				if shouldBlock {
					_, _ = io.WriteString(w, `{"code":0,"message":"success","data":{"accepted":false,"blocked":true,"message":"已开启全量扫描安全保护"}}`)
					return
				}
				_, _ = io.WriteString(w, `{"code":0,"message":"success","data":{"accepted":true,"blocked":false,"refreshed_cache":true,"scan_queued":true,"message":"queued"}}`)
			default:
				http.NotFound(w, r)
			}
		}))
	}

	srvA := makeServer(&callsA, &blockFullA)
	defer srvA.Close()
	srvB := makeServer(&callsB, nil)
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
		settings.KeyStrmToken:   "tok-gy",
	}); err != nil {
		t.Fatal(err)
	}

	strmDir := t.TempDir()
	localAccounts := []*domain.Account{{
		ID:         1,
		Name:       "115strm",
		DriverType: "localfs",
		IsActive:   true,
		Config:     fmt.Sprintf(`{"root_path":%q}`, strmDir),
	}}

	gySvc := guanying.New(guanying.Options{
		Settings: settingsSvc,
		StrmDir:  strmDir,
		ListAccounts: func(context.Context) ([]*domain.Account, error) {
			return localAccounts, nil
		},
	})
	state, err := gySvc.Replace(ctx, []guanying.UpdateRequest{
		{Name: "观影 A", ServerURL: srvA.URL, Token: "gy_whk_a"},
		{Name: "观影 B", ServerURL: srvB.URL, Token: "gy_whk_b"},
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
		Name:         "云下载任务",
		AccountID:    1,
		ParentID:     "library",
		OutputFolder: "云下载",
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
		Name:        "观影增量联动",
		TriggerType: domain.AutomationTriggerDaily,
		Status:      domain.AutomationStatusRunning,
		Actions: mustJSON([]RuleAction{
			{ID: "a1", Type: domain.AutomationActionStrm, Params: map[string]any{"task_id": 10, "run_mode": "full"}},
			{ID: "a2", Type: domain.AutomationActionGuanyingRefresh, Params: map[string]any{"guanying_id": idA, "storage_id": 11}},
			{ID: "a3", Type: domain.AutomationActionGuanyingRefresh, Params: map[string]any{"guanying_id": idB, "mode": "storage", "storage_id": "11"}},
		}),
	})
	runsRepo := &automationRunRepo{}
	svc := New(Options{
		Rules:    rulesRepo,
		Runs:     runsRepo,
		Strm:     strmSvc,
		Organize: mediaorganize.NewService(mediaorganize.ServiceOptions{Repo: newMediaOrganizeTaskRepo()}),
		Guanying: gySvc,
	})

	// ListOptions 应返回 guanying_configs
	opts, err := svc.ListOptions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	gyOpts, ok := opts["guanying_configs"].([]map[string]any)
	if !ok || len(gyOpts) != 2 || gyOpts[0]["id"] != idA || gyOpts[0]["server_url"] != srvA.URL {
		t.Fatalf("ListOptions guanying_configs 异常: %+v", opts["guanying_configs"])
	}

	// 第一次执行：新增「沙丘2」，两个观影实例都应收到零映射换算后的路径
	svc.runRule(queuedRun{ruleID: 1, triggerSource: "manual"})
	mu.Lock()
	gotA := append([]refreshCall(nil), callsA...)
	gotB := append([]refreshCall(nil), callsB...)
	mu.Unlock()
	wantPaths := []string{"/云下载/沙丘2 (2024)"}
	if len(gotA) != 1 || gotA[0].source != "litepan" || gotA[0].storageID != 11 || !slices.Equal(gotA[0].paths, wantPaths) {
		t.Fatalf("观影 A 首次增量异常: %+v", gotA)
	}
	if len(gotB) != 1 || gotB[0].source != "litepan" || gotB[0].storageID != 11 || !slices.Equal(gotB[0].paths, wantPaths) {
		t.Fatalf("观影 B 首次增量异常（多实例不应互抢）: %+v", gotB)
	}
	runsRepo.mu.Lock()
	firstRun := runsRepo.runs[1]
	runsRepo.mu.Unlock()
	if firstRun == nil || firstRun.Status != domain.AutomationRunSuccess {
		t.Fatalf("首次运行状态异常: run=%+v", firstRun)
	}
	if !strings.Contains(string(firstRun.Result), "已按路径通知观影增量扫描（115strm，1 个路径）") {
		t.Fatalf("步骤消息不符合预期: %s", string(firstRun.Result))
	}

	// 第二次执行：无变动应直接跳过，不再发送 refresh 请求
	time.Sleep(10 * time.Millisecond)
	svc.runRule(queuedRun{ruleID: 1, triggerSource: "manual"})
	mu.Lock()
	countA2, countB2 := len(callsA), len(callsB)
	mu.Unlock()
	if countA2 != 1 || countB2 != 1 {
		t.Fatalf("无变动二次执行应跳过: A=%d B=%d", countA2, countB2)
	}

	// 全量扫描被观影拦截时，步骤应失败并带清晰错误提示
	mu.Lock()
	blockFullA = true
	mu.Unlock()
	step := svc.executeActionWithTracker(ctx, preparedAction{
		RuleAction: RuleAction{
			ID:   "a-full",
			Type: domain.AutomationActionGuanyingRefresh,
			Params: map[string]any{
				"guanying_id": idA,
				"mode":        "storage",
				"storage_id":  11,
				"scan_mode":   "full",
			},
		},
	}, nil, newRunChangeTracker())
	if step["status"] != "failed" || !strings.Contains(anyString(step["message"]), "观影已拦截全量扫描请求") {
		t.Fatalf("全量扫描拦截应返回失败步骤: %+v", step)
	}

	// 校验逻辑：默认 mode=storage 缺 storage_id、非法 scan_mode/fallback_mode、无效配置 ID 均应拦截；global 模式合法
	val, err := svc.ValidateRule(ctx, []RuleAction{
		{Type: domain.AutomationActionGuanyingRefresh, Params: map[string]any{"guanying_id": idA}},
		{Type: domain.AutomationActionGuanyingRefresh, Params: map[string]any{"guanying_id": idA, "mode": "bad"}},
		{Type: domain.AutomationActionGuanyingRefresh, Params: map[string]any{"guanying_id": idA, "storage_id": 11, "scan_mode": "bad"}},
		{Type: domain.AutomationActionGuanyingRefresh, Params: map[string]any{"guanying_id": idA, "storage_id": 11, "fallback_mode": "bad"}},
		{Type: domain.AutomationActionGuanyingRefresh, Params: map[string]any{"guanying_id": "gy-missing", "storage_id": 11}},
		{Type: domain.AutomationActionGuanyingRefresh, Params: map[string]any{"guanying_id": idA, "mode": "global"}},
		{Type: domain.AutomationActionGuanyingRefresh, Params: map[string]any{"guanying_id": idA, "storage_id": float64(11)}},
	})
	if err != nil || val.OK || len(val.Issues) != 5 {
		t.Fatalf("ValidateRule 结果异常: val=%+v err=%v", val, err)
	}
}
