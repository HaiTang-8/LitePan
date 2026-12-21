package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"litepan/internal/guanying"
	"litepan/internal/settings"
	"litepan/internal/store"
)

func TestGuanyingAdminHandlers(t *testing.T) {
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

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/webhooks/storages":
			_, _ = io.WriteString(w, `{"code":0,"message":"success","data":[{"id":11,"name":"115strm","type":"webdav","mount_path":"/dav/115strm"}]}`)
		case "/api/v1/webhooks/refresh":
			_, _ = io.WriteString(w, `{"code":0,"message":"success","data":{"accepted":true,"blocked":false,"refreshed_cache":true,"scan_queued":true,"message":"ok"}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	gySvc := guanying.New(guanying.Options{Settings: settingsSvc, StrmDir: t.TempDir()})
	h := &Handler{guanying: gySvc}

	// PUT /api/admin/guanying/configs
	putBody, _ := json.Marshal(map[string]any{
		"items": []map[string]any{{
			"name":       "观影",
			"server_url": upstream.URL + "/",
			"token":      "gy_whk_api_secret",
		}},
	})
	rec := httptest.NewRecorder()
	h.replaceGuanyingConfigs(rec, httptest.NewRequest(http.MethodPut, "/api/admin/guanying/configs", bytes.NewReader(putBody)))
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT status=%d body=%s", rec.Code, rec.Body.String())
	}
	var putResp struct {
		Success bool           `json:"success"`
		Data    guanying.State `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &putResp); err != nil || !putResp.Success || len(putResp.Data.Items) != 1 {
		t.Fatalf("PUT 响应异常: %s", rec.Body.String())
	}
	cfgID := putResp.Data.Items[0].ID
	if putResp.Data.Items[0].Token != "********" || !putResp.Data.Items[0].HasToken {
		t.Fatalf("Token 未正确脱敏: %+v", putResp.Data.Items[0])
	}

	// GET /api/admin/guanying/configs
	rec = httptest.NewRecorder()
	h.listGuanyingConfigs(rec, httptest.NewRequest(http.MethodGet, "/api/admin/guanying/configs", nil))
	if rec.Code != http.StatusOK || bytes.Contains(rec.Body.Bytes(), []byte("gy_whk_api_secret")) {
		t.Fatalf("GET 响应异常或泄露明文: code=%d body=%s", rec.Code, rec.Body.String())
	}

	// POST /api/admin/guanying/test (empty body -> default config)
	rec = httptest.NewRecorder()
	h.testGuanyingConfig(rec, httptest.NewRequest(http.MethodPost, "/api/admin/guanying/test", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST test status=%d body=%s", rec.Code, rec.Body.String())
	}
	var testResp struct {
		Success bool                `json:"success"`
		Data    guanying.TestResult `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &testResp); err != nil || !testResp.Success || !testResp.Data.OK || testResp.Data.StorageCount != 1 {
		t.Fatalf("POST test 响应异常: %s", rec.Body.String())
	}

	// GET /api/admin/guanying/storages?config_id=...
	rec = httptest.NewRecorder()
	h.listGuanyingStorages(rec, httptest.NewRequest(http.MethodGet, "/api/admin/guanying/storages?config_id="+cfgID, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET storages status=%d body=%s", rec.Code, rec.Body.String())
	}
	var storagesResp struct {
		Success bool               `json:"success"`
		Data    []guanying.Storage `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &storagesResp); err != nil || !storagesResp.Success || len(storagesResp.Data) != 1 || storagesResp.Data[0].ID != 11 {
		t.Fatalf("GET storages 响应异常: %s", rec.Body.String())
	}

	// POST /api/admin/guanying/refresh
	refreshBody, _ := json.Marshal(map[string]any{
		"config_id":  cfgID,
		"mode":       "storage",
		"storage_id": 11,
		"paths":      []string{"/云下载/沙丘2 (2024)"},
	})
	rec = httptest.NewRecorder()
	h.refreshGuanying(rec, httptest.NewRequest(http.MethodPost, "/api/admin/guanying/refresh", bytes.NewReader(refreshBody)))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST refresh status=%d body=%s", rec.Code, rec.Body.String())
	}
	var refreshResp struct {
		Success bool                   `json:"success"`
		Data    guanying.RefreshResult `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &refreshResp); err != nil || !refreshResp.Success || refreshResp.Data.Mode != "path" || refreshResp.Data.PathsCount != 1 {
		t.Fatalf("POST refresh 响应异常: %s", rec.Body.String())
	}
}
