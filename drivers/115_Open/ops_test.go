package pan115open

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"litepan/internal/driver"
)

type memPickStore struct {
	data map[string]string
}

func (m *memPickStore) GetPickCode(fileID string) string { return m.data[fileID] }
func (m *memPickStore) SetPickCode(fileID, pickCode string) {
	if m.data == nil {
		m.data = map[string]string{}
	}
	m.data[fileID] = pickCode
}
func (m *memPickStore) DeletePickCode(fileID string) { delete(m.data, fileID) }

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func jsonResponse(status int, body any) *http.Response {
	raw, _ := json.Marshal(body)
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(string(raw))),
	}
}

func TestResolve115DownloadTTL(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	cases := []struct {
		name string
		url  string
		want time.Duration
	}{
		{
			name: "1h expiry clamps to 45m",
			url:  "https://cdnfhnfile.115cdn.net/v.mp4?t=1700003600&k=abc",
			want: 45 * time.Minute,
		},
		{
			name: "30m expiry keeps 10m safety margin",
			url:  "https://cdnfhnfile.115cdn.net/v.mp4?t=1700001800",
			want: 20 * time.Minute,
		},
		{
			name: "10m expiry caps to default 5m",
			url:  "https://cdnfhnfile.115cdn.net/v.mp4?t=1700000600",
			want: downloadLinkTTL,
		},
		{
			name: "90s expiry does not invert to 5m",
			url:  "https://cdnfhnfile.115cdn.net/v.mp4?t=1700000090",
			want: 45 * time.Second,
		},
		{
			name: "already expired clamps to 1s",
			url:  "https://cdnfhnfile.115cdn.net/v.mp4?t=1699999990",
			want: time.Second,
		},
		{
			name: "missing t param falls back to default 5m",
			url:  "https://cdnfhnfile.115cdn.net/v.mp4?k=abc",
			want: downloadLinkTTL,
		},
	}
	for _, tc := range cases {
		if got := resolve115DownloadTTL(tc.url, now); got != tc.want {
			t.Fatalf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestPickCodePersistsAcrossDriverInstances(t *testing.T) {
	store := &memPickStore{}
	d1 := &Driver{}
	d1.SetPickCodeStore(store)
	d1.rememberPickCode(fileEntry{Fid: "12345", Pc: "pc_abc123"})

	if got := d1.cachedPickCode("12345"); got != "pc_abc123" {
		t.Fatalf("d1 cachedPickCode = %q", got)
	}

	d2 := &Driver{}
	d2.SetPickCodeStore(store)
	if got := d2.cachedPickCode("12345"); got != "pc_abc123" {
		t.Fatalf("d2 cachedPickCode = %q, want pc_abc123", got)
	}
}

func TestListAllFilesRemembersPickCodes(t *testing.T) {
	store := &memPickStore{}
	d := &Driver{
		token: "tok",
		client: &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Host != "proapi.115.com" || r.URL.Path != pathList {
					t.Fatalf("unexpected request: %s", r.URL.String())
				}
				if r.URL.Query().Get("offset") != "0" {
					return jsonResponse(http.StatusOK, map[string]any{
						"state": true,
						"count": 2,
						"data":  []map[string]any{},
					}), nil
				}
				return jsonResponse(http.StatusOK, map[string]any{
					"state": true,
					"count": 2,
					"data": []map[string]any{
						{
							"fid": "88001",
							"pid": "0",
							"fn":  "S04E05.mp4",
							"fs":  513967032,
							"pc":  "pc_s04e05",
							"fc":  "1",
							"aid": "1",
						},
						{
							"fid": "88002",
							"pid": "0",
							"fn":  "trashed.mp4",
							"fs":  1024,
							"pc":  "pc_trashed",
							"fc":  "1",
							"aid": "7",
						},
					},
				}), nil
			}),
		},
	}
	d.SetPickCodeStore(store)

	res, err := d.ListAllFiles(context.Background(), "0")
	if err != nil {
		t.Fatalf("ListAllFiles: %v", err)
	}
	if len(res.Entries) != 1 || res.Entries[0].FileID != "88001" {
		t.Fatalf("unexpected entries: %+v", res.Entries)
	}
	if d.cachedPickCode("88001") != "pc_s04e05" || store.GetPickCode("88001") != "pc_s04e05" {
		t.Fatalf("valid file pick_code not persisted: cached=%q store=%q", d.cachedPickCode("88001"), store.GetPickCode("88001"))
	}
	if d.cachedPickCode("88002") != "" || store.GetPickCode("88002") != "" {
		t.Fatalf("trashed file pick_code must not be stored: cached=%q store=%q", d.cachedPickCode("88002"), store.GetPickCode("88002"))
	}
}

func TestResolveDownloadStalePickCodeSelfHeals(t *testing.T) {
	store := &memPickStore{data: map[string]string{"99001": "pc_stale"}}
	var downCalls, infoCalls atomic.Int32

	d := &Driver{
		token: "tok",
		client: &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				switch r.URL.Path {
				case pathDownload:
					downCalls.Add(1)
					if err := r.ParseForm(); err != nil {
						t.Fatalf("ParseForm: %v", err)
					}
					switch r.Form.Get("pick_code") {
					case "pc_stale":
						return jsonResponse(http.StatusOK, map[string]any{
							"state":   false,
							"code":    430004,
							"message": "pick_code expired",
						}), nil
					case "pc_fresh":
						return jsonResponse(http.StatusOK, map[string]any{
							"state": true,
							"data": map[string]any{
								"99001": map[string]any{
									"file_name": "Movie.mkv",
									"file_size": "2048",
									"url":       "https://cdn.115.example/movie.mkv?t=1900000000",
								},
							},
						}), nil
					default:
						t.Fatalf("unexpected pick_code: %q", r.Form.Get("pick_code"))
					}
				case pathFileInfo:
					infoCalls.Add(1)
					if got := r.URL.Query().Get("file_id"); got != "99001" {
						t.Fatalf("file_id = %q, want 99001", got)
					}
					return jsonResponse(http.StatusOK, map[string]any{
						"state": true,
						"data": map[string]any{
							"fid": "99001",
							"fn":  "Movie.mkv",
							"fs":  2048,
							"pc":  "pc_fresh",
						},
					}), nil
				default:
					t.Fatalf("unexpected path: %s", r.URL.Path)
				}
				return nil, nil
			}),
		},
	}
	d.SetPickCodeStore(store)

	info, err := d.ResolveDownload(context.Background(), driver.DownloadRequest{FileID: "99001"})
	if err != nil {
		t.Fatalf("ResolveDownload: %v", err)
	}
	if info.URL != "https://cdn.115.example/movie.mkv?t=1900000000" {
		t.Fatalf("URL = %q", info.URL)
	}
	if info.FileName != "Movie.mkv" || info.Size != 2048 {
		t.Fatalf("metadata = (%q, %d), want (Movie.mkv, 2048)", info.FileName, info.Size)
	}
	if downCalls.Load() != 2 || infoCalls.Load() != 1 {
		t.Fatalf("downCalls=%d infoCalls=%d, want 2 and 1", downCalls.Load(), infoCalls.Load())
	}
	if d.cachedPickCode("99001") != "pc_fresh" || store.GetPickCode("99001") != "pc_fresh" {
		t.Fatalf("pick_code not refreshed: cached=%q store=%q", d.cachedPickCode("99001"), store.GetPickCode("99001"))
	}
}

func TestParseDownloadEntryPreservesMetadata(t *testing.T) {
	cases := []struct {
		name     string
		raw      string
		wantURL  string
		wantSize int64
		wantName string
	}{
		{
			name:     "plain url string with numeric file_size",
			raw:      `{"file_name":"demo.mkv","file_size":513967032,"url":"https://cdn.example/demo.mkv"}`,
			wantURL:  "https://cdn.example/demo.mkv",
			wantSize: 513967032,
			wantName: "demo.mkv",
		},
		{
			name:     "plain url string with string file_size",
			raw:      `{"file_name":"demo2.mkv","file_size":"987654","url":"https://cdn.example/demo2.mkv"}`,
			wantURL:  "https://cdn.example/demo2.mkv",
			wantSize: 987654,
			wantName: "demo2.mkv",
		},
		{
			name:     "nested url object preserves file_name and file_size",
			raw:      `{"file_name":"nested.mp4","file_size":4096,"url":{"url":"https://cdn.example/nested.mp4"}}`,
			wantURL:  "https://cdn.example/nested.mp4",
			wantSize: 4096,
			wantName: "nested.mp4",
		},
		{
			name:     "raw string fallback",
			raw:      `"https://cdn.example/raw.mp4"`,
			wantURL:  "https://cdn.example/raw.mp4",
			wantSize: 0,
			wantName: "",
		},
	}
	for _, tc := range cases {
		u, sz, n, ok := parseDownloadEntry(json.RawMessage(tc.raw))
		if !ok || u != tc.wantURL || sz != tc.wantSize || n != tc.wantName {
			t.Fatalf("%s: got (%q, %d, %q, %v), want (%q, %d, %q, true)",
				tc.name, u, sz, n, ok, tc.wantURL, tc.wantSize, tc.wantName)
		}
	}
}
