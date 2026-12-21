package dav

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"litepan/internal/core/driverexec"
	"litepan/internal/domain"
	"litepan/internal/driver"
	"litepan/internal/file"
	"litepan/pkg/security"
)

type exposedTestAccounts struct {
	domain.AccountRepository
	list []*domain.Account
}

func (a exposedTestAccounts) List(context.Context) ([]*domain.Account, error) {
	return a.list, nil
}

type exposedTestConfigs struct {
	domain.ConfigRepository
	mu     sync.RWMutex
	values map[string]string
	errs   map[string]error
}

var testAdminPassHash = security.HashPassword("secret123")

func newExposedTestConfigs() *exposedTestConfigs {
	return &exposedTestConfigs{
		values: map[string]string{
			configAdminUsername: "admin",
			configAdminPassword: testAdminPassHash,
			configWebDAVEnabled: "true",
		},
		errs: map[string]error{},
	}
}

func (c *exposedTestConfigs) Get(_ context.Context, key string) (string, bool, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if err := c.errs[key]; err != nil {
		return "", false, err
	}
	v, ok := c.values[key]
	return v, ok, nil
}

func (c *exposedTestConfigs) SetErr(key string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil {
		delete(c.errs, key)
		return
	}
	c.errs[key] = err
}

func (c *exposedTestConfigs) Set(_ context.Context, key, val string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.values[key] = val
	return nil
}

type exposedTestDriver struct {
	driver.Driver
	items []domain.FileItem
}

func (d *exposedTestDriver) ListFiles(context.Context, string) ([]domain.FileItem, error) {
	return d.items, nil
}

type exposedTestProvider struct {
	drivers map[int64]driver.Driver
}

func (p exposedTestProvider) Get(_ context.Context, accountID int64) (driver.Driver, error) {
	return p.drivers[accountID], nil
}

func newExposedTestServer(t *testing.T, configs domain.ConfigRepository) *Server {
	t.Helper()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	accounts := exposedTestAccounts{
		list: []*domain.Account{
			{ID: 1, Name: "115", IsActive: true, CreatedAt: now},
			{ID: 2, Name: "115strm", IsActive: true, CreatedAt: now},
			{ID: 3, Name: "disabled", IsActive: false, CreatedAt: now},
		},
	}
	provider := exposedTestProvider{
		drivers: map[int64]driver.Driver{
			1: &exposedTestDriver{items: []domain.FileItem{{ID: "f1", Name: "movie.mkv", Size: 100, ModTime: now}}},
			2: &exposedTestDriver{items: []domain.FileItem{{ID: "f2", Name: "movie.strm", Size: 64, ModTime: now}}},
		},
	}
	files := file.NewService(driverexec.New(provider, nil), nil, accounts, nil, nil, nil)
	return New(Deps{
		Accounts: accounts,
		Configs:  configs,
		Files:    files,
		DataDir:  t.TempDir(),
	})
}

func doWebDAVReq(srv *Server, method, target string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, nil)
	req.SetBasicAuth("admin", "secret123")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

func TestWebDAVExposedAccountsDefaultUnrestricted(t *testing.T) {
	configs := newExposedTestConfigs()
	srv := newExposedTestServer(t, configs)

	for _, val := range []string{"", "*"} {
		if val != "" {
			_ = configs.Set(t.Context(), configWebDAVExposedAccounts, val)
		}
		prop := doWebDAVReq(srv, "PROPFIND", "/dav/", map[string]string{"Depth": "1"})
		if prop.Code != http.StatusMultiStatus {
			t.Fatalf("val=%q PROPFIND /dav/ status=%d body=%s", val, prop.Code, prop.Body.String())
		}
		body := prop.Body.String()
		if !strings.Contains(body, "/dav/115") || !strings.Contains(body, "/dav/115strm") {
			t.Fatalf("val=%q expected both active accounts in PROPFIND: %s", val, body)
		}
		if strings.Contains(body, "/dav/disabled") {
			t.Fatalf("val=%q inactive account should not appear: %s", val, body)
		}

		htmlRec := doWebDAVReq(srv, http.MethodGet, "/dav/", nil)
		if htmlRec.Code != http.StatusOK {
			t.Fatalf("val=%q GET /dav/ status=%d", val, htmlRec.Code)
		}
		if !strings.Contains(htmlRec.Body.String(), "115/") || !strings.Contains(htmlRec.Body.String(), "115strm/") {
			t.Fatalf("val=%q expected both accounts in HTML index: %s", val, htmlRec.Body.String())
		}

		if rec := doWebDAVReq(srv, "PROPFIND", "/dav/115", map[string]string{"Depth": "1"}); rec.Code != http.StatusMultiStatus {
			t.Fatalf("val=%q PROPFIND /dav/115 status=%d", val, rec.Code)
		}
		if rec := doWebDAVReq(srv, "PROPFIND", "/dav/115strm", map[string]string{"Depth": "1"}); rec.Code != http.StatusMultiStatus {
			t.Fatalf("val=%q PROPFIND /dav/115strm status=%d", val, rec.Code)
		}
	}
}

func TestWebDAVExposedAccountsRestrictedSingleAccount(t *testing.T) {
	configs := newExposedTestConfigs()
	_ = configs.Set(t.Context(), configWebDAVExposedAccounts, "[2]")
	srv := newExposedTestServer(t, configs)

	propRoot := doWebDAVReq(srv, "PROPFIND", "/dav/", map[string]string{"Depth": "1"})
	if propRoot.Code != http.StatusMultiStatus {
		t.Fatalf("PROPFIND /dav/ status=%d", propRoot.Code)
	}
	if strings.Contains(propRoot.Body.String(), "/dav/115<") || strings.Contains(propRoot.Body.String(), "/dav/115/") {
		t.Fatalf("hidden account 115 leaked in PROPFIND /dav/: %s", propRoot.Body.String())
	}
	if !strings.Contains(propRoot.Body.String(), "/dav/115strm") {
		t.Fatalf("exposed account 115strm missing in PROPFIND /dav/: %s", propRoot.Body.String())
	}

	htmlRoot := doWebDAVReq(srv, http.MethodGet, "/dav/", nil)
	if htmlRoot.Code != http.StatusOK {
		t.Fatalf("GET /dav/ status=%d", htmlRoot.Code)
	}
	if strings.Contains(htmlRoot.Body.String(), `>115/<`) || !strings.Contains(htmlRoot.Body.String(), `>115strm/<`) {
		t.Fatalf("unexpected HTML index: %s", htmlRoot.Body.String())
	}

	if rec := doWebDAVReq(srv, "PROPFIND", "/dav/115strm", map[string]string{"Depth": "1"}); rec.Code != http.StatusMultiStatus {
		t.Fatalf("PROPFIND /dav/115strm status=%d", rec.Code)
	}
	if rec := doWebDAVReq(srv, http.MethodGet, "/dav/115strm", nil); rec.Code != http.StatusOK {
		t.Fatalf("GET /dav/115strm status=%d", rec.Code)
	}
	if rec := doWebDAVReq(srv, http.MethodHead, "/dav/115strm/movie.strm", nil); rec.Code != http.StatusOK {
		t.Fatalf("HEAD /dav/115strm/movie.strm status=%d", rec.Code)
	}

	if got := srv.propfindAccountID(t.Context(), "/115"); got != 0 {
		t.Fatalf("propfindAccountID(/115) = %d, want 0", got)
	}
	if got := srv.propfindAccountID(t.Context(), "/115strm"); got != 2 {
		t.Fatalf("propfindAccountID(/115strm) = %d, want 2", got)
	}

	if err := srv.fs.Mkdir(t.Context(), "/115/newdir", 0o755); !os.IsNotExist(err) {
		t.Fatalf("fs.Mkdir(/115/newdir) err=%v, want os.ErrNotExist", err)
	}

	blocked := []struct {
		method  string
		path    string
		headers map[string]string
		status  int
	}{
		{"PROPFIND", "/dav/115", map[string]string{"Depth": "1"}, http.StatusNotFound},
		{"PROPFIND", "/dav/115/movie.mkv", map[string]string{"Depth": "0"}, http.StatusNotFound},
		{http.MethodGet, "/dav/115", nil, http.StatusNotFound},
		{http.MethodGet, "/dav/115/movie.mkv", nil, http.StatusNotFound},
		{http.MethodHead, "/dav/115/movie.mkv", nil, http.StatusNotFound},
		{http.MethodPut, "/dav/115/new.txt", nil, http.StatusNotFound},
		{"MKCOL", "/dav/115/newdir", nil, http.StatusConflict},
		{http.MethodDelete, "/dav/115/movie.mkv", nil, http.StatusNotFound},
		{"MOVE", "/dav/115/movie.mkv", map[string]string{"Destination": "http://example.com/dav/115/renamed.mkv"}, http.StatusNotFound},
	}
	for _, tc := range blocked {
		rec := doWebDAVReq(srv, tc.method, tc.path, tc.headers)
		if rec.Code != tc.status {
			t.Fatalf("%s %s status=%d, want %d, body=%s", tc.method, tc.path, rec.Code, tc.status, rec.Body.String())
		}
	}
}

func TestWebDAVExposedAccountsRestrictedEmptyList(t *testing.T) {
	configs := newExposedTestConfigs()
	_ = configs.Set(t.Context(), configWebDAVExposedAccounts, "[]")
	srv := newExposedTestServer(t, configs)

	propRoot := doWebDAVReq(srv, "PROPFIND", "/dav/", map[string]string{"Depth": "1"})
	if propRoot.Code != http.StatusMultiStatus {
		t.Fatalf("PROPFIND /dav/ status=%d", propRoot.Code)
	}
	if strings.Contains(propRoot.Body.String(), "/dav/115") {
		t.Fatalf("expected empty root PROPFIND, got %s", propRoot.Body.String())
	}

	htmlRoot := doWebDAVReq(srv, http.MethodGet, "/dav/", nil)
	if htmlRoot.Code != http.StatusOK || strings.Contains(htmlRoot.Body.String(), "115") {
		t.Fatalf("expected empty HTML index, status=%d body=%s", htmlRoot.Code, htmlRoot.Body.String())
	}

	for _, p := range []string{"/dav/115", "/dav/115strm"} {
		if rec := doWebDAVReq(srv, "PROPFIND", p, map[string]string{"Depth": "1"}); rec.Code != http.StatusNotFound {
			t.Fatalf("PROPFIND %s status=%d, want 404", p, rec.Code)
		}
		if rec := doWebDAVReq(srv, http.MethodGet, p, nil); rec.Code != http.StatusNotFound {
			t.Fatalf("GET %s status=%d, want 404", p, rec.Code)
		}
	}
}

func TestWebDAVConfigErrorsAndMalformedJSONReturn500(t *testing.T) {
	cases := []struct {
		name  string
		setup func(*exposedTestConfigs)
	}{
		{
			name: "invalid_json",
			setup: func(c *exposedTestConfigs) {
				_ = c.Set(t.Context(), configWebDAVExposedAccounts, "not-json")
			},
		},
		{
			name: "exposed_accounts_db_error",
			setup: func(c *exposedTestConfigs) {
				c.SetErr(configWebDAVExposedAccounts, errors.New("sqlite busy"))
			},
		},
		{
			name: "webdav_enabled_db_error",
			setup: func(c *exposedTestConfigs) {
				c.SetErr(configWebDAVEnabled, errors.New("sqlite down"))
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			configs := newExposedTestConfigs()
			tc.setup(configs)
			srv := newExposedTestServer(t, configs)

			reqs := []struct {
				method  string
				path    string
				headers map[string]string
			}{
				{"PROPFIND", "/dav/", map[string]string{"Depth": "1"}},
				{"PROPFIND", "/dav/115", map[string]string{"Depth": "1"}},
				{"PROPFIND", "/dav/115strm", map[string]string{"Depth": "1"}},
				{http.MethodGet, "/dav/", nil},
				{http.MethodGet, "/dav/115", nil},
				{http.MethodHead, "/dav/115", nil},
			}
			for _, req := range reqs {
				rec := doWebDAVReq(srv, req.method, req.path, req.headers)
				if rec.Code != http.StatusInternalServerError {
					t.Fatalf("%s %s status=%d, want 500, body=%s", req.method, req.path, rec.Code, rec.Body.String())
				}
			}

			if tc.name != "webdav_enabled_db_error" {
				if got := srv.propfindAccountID(t.Context(), "/115"); got != 0 {
					t.Fatalf("propfindAccountID(/115) = %d, want 0", got)
				}
				if got := srv.propfindAccountID(t.Context(), "/115strm"); got != 0 {
					t.Fatalf("propfindAccountID(/115strm) = %d, want 0", got)
				}
			}
		})
	}
}

func TestIsAccountExposedByRawConfig(t *testing.T) {
	active := &domain.Account{ID: 2, Name: "115strm", IsActive: true}
	inactive := &domain.Account{ID: 3, Name: "disabled", IsActive: false}

	if ok, err := IsAccountExposedByRawConfig("[2]", true, nil); err != nil || ok {
		t.Fatalf("nil acc = (%v, %v), want (false, nil)", ok, err)
	}
	if ok, err := IsAccountExposedByRawConfig("[3]", true, inactive); err != nil || ok {
		t.Fatalf("inactive acc = (%v, %v), want (false, nil)", ok, err)
	}
	if ok, err := IsAccountExposedByRawConfig("not-json", false, active); err != nil || !ok {
		t.Fatalf("absent config = (%v, %v), want (true, nil)", ok, err)
	}
	for _, raw := range []string{"", "  ", "*"} {
		if ok, err := IsAccountExposedByRawConfig(raw, true, active); err != nil || !ok {
			t.Fatalf("raw=%q = (%v, %v), want (true, nil)", raw, ok, err)
		}
	}
	if ok, err := IsAccountExposedByRawConfig("[2]", true, active); err != nil || !ok {
		t.Fatalf("matching id = (%v, %v), want (true, nil)", ok, err)
	}
	if ok, err := IsAccountExposedByRawConfig("[1]", true, active); err != nil || ok {
		t.Fatalf("non-matching id = (%v, %v), want (false, nil)", ok, err)
	}
	if ok, err := IsAccountExposedByRawConfig("{bad", true, active); err == nil || ok || !strings.Contains(err.Error(), "invalid webdav_exposed_accounts") {
		t.Fatalf("invalid json = (%v, %v), want error", ok, err)
	}
}

func TestResolverNilConfigsDefaultsToUnrestricted(t *testing.T) {
	srv := newExposedTestServer(t, nil)
	node, err := srv.resolver.Resolve(t.Context(), "/115")
	if err != nil || node.Account == nil || node.Account.ID != 1 {
		t.Fatalf("Resolve(/115) = %+v, err=%v", node, err)
	}
	if _, err := srv.resolver.Resolve(t.Context(), "/disabled"); !os.IsNotExist(err) {
		t.Fatalf("Resolve(/disabled) err=%v, want os.ErrNotExist", err)
	}
}
