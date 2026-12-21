package playback

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"litepan/internal/cache"
	"litepan/internal/core/driverexec"
	"litepan/internal/domain"
	"litepan/internal/driver"
)

type redirectMetaDriver struct {
	url           string
	mode          domain.DownloadMode
	forceProxy    bool
	linkName      string
	linkSize      int64
	fileInfoCalls atomic.Int32
}

func (d *redirectMetaDriver) Config() driver.Config      { return driver.Config{Name: "115_open"} }
func (d *redirectMetaDriver) GetAddition() any           { return &struct{}{} }
func (d *redirectMetaDriver) Init(context.Context) error { return nil }
func (d *redirectMetaDriver) Drop(context.Context) error { return nil }
func (d *redirectMetaDriver) Ping(context.Context) error { return nil }
func (d *redirectMetaDriver) ListFiles(context.Context, string) ([]domain.FileItem, error) {
	return nil, nil
}
func (d *redirectMetaDriver) ResolveDownload(context.Context, driver.DownloadRequest) (*domain.DownloadInfo, error) {
	u := d.url
	if u == "" {
		u = "https://cdn.example/video.mp4"
	}
	return &domain.DownloadInfo{
		URL:        u,
		Mode:       d.mode,
		ForceProxy: d.forceProxy,
		FileName:   d.linkName,
		Size:       d.linkSize,
	}, nil
}
func (d *redirectMetaDriver) GetFileInfo(context.Context, string) (*domain.FileItem, error) {
	d.fileInfoCalls.Add(1)
	return &domain.FileItem{ID: "f1", Name: "video.mp4", Size: 1024}, nil
}

type redirectMetaProvider struct{ drv driver.Driver }

func (p redirectMetaProvider) Get(context.Context, int64) (driver.Driver, error) { return p.drv, nil }

func TestServeHTTPPure302SkipsGetFileInfo(t *testing.T) {
	c := cache.NewService(cache.Options{MaxItems: 100, MemLimit: 4 << 20})
	defer c.Close()

	drv := &redirectMetaDriver{mode: domain.DownloadRedirect}
	svc := NewService(driverexec.New(redirectMetaProvider{drv: drv}, nil), c)

	req := httptest.NewRequest(http.MethodGet, "/api/files/download", nil)
	req.Header.Set("User-Agent", "aria2/1.36.0")
	rec := httptest.NewRecorder()

	if err := svc.ServeHTTP(rec, req, Request{AccountID: 1, FileID: "f1"}, Intent{}); err != nil {
		t.Fatalf("ServeHTTP: %v", err)
	}
	if rec.Code != http.StatusFound {
		t.Fatalf("status = %d, want 302", rec.Code)
	}
	if got := drv.fileInfoCalls.Load(); got != 0 {
		t.Fatalf("pure 302 ServeHTTP should not call GetFileInfo, got %d calls", got)
	}
}

func TestServeHTTPForceProxyBackfillsMetadataFromCachedRedirect(t *testing.T) {
	payload := bytes.Repeat([]byte("a"), 1024)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "video.mp4", (domain.FileItem{}).ModTime, bytes.NewReader(payload))
	}))
	defer upstream.Close()

	c := cache.NewService(cache.Options{MaxItems: 100, MemLimit: 4 << 20})
	defer c.Close()

	drv := &redirectMetaDriver{url: upstream.URL, mode: domain.DownloadRedirect}
	svc := NewService(driverexec.New(redirectMetaProvider{drv: drv}, nil), c)

	// 首次纯 302：缓存无 FileMeta 的条目，0 次 GetFileInfo
	req302 := httptest.NewRequest(http.MethodGet, "/api/files/download", nil)
	req302.Header.Set("User-Agent", "TestPlayer/1.0")
	rec302 := httptest.NewRecorder()
	if err := svc.ServeHTTP(rec302, req302, Request{AccountID: 1, FileID: "f1"}, Intent{}); err != nil {
		t.Fatalf("pure 302 ServeHTTP: %v", err)
	}
	if drv.fileInfoCalls.Load() != 0 {
		t.Fatalf("pure 302 should not call GetFileInfo, got %d", drv.fileInfoCalls.Load())
	}

	// 随后同一文件+UA 走 force_proxy=1：应从缓存条目补齐 1 次 GetFileInfo 并更新缓存
	reqProxy := httptest.NewRequest(http.MethodHead, "/api/files/download?force_proxy=1", nil)
	reqProxy.Header.Set("User-Agent", "TestPlayer/1.0")
	recProxy := httptest.NewRecorder()
	if err := svc.ServeHTTP(recProxy, reqProxy, Request{AccountID: 1, FileID: "f1"}, Intent{ForceProxy: true}); err != nil {
		t.Fatalf("force_proxy ServeHTTP: %v", err)
	}
	if recProxy.Code != http.StatusOK {
		t.Fatalf("force_proxy status = %d, want 200", recProxy.Code)
	}
	if drv.fileInfoCalls.Load() != 1 {
		t.Fatalf("force_proxy should call GetFileInfo once, got %d", drv.fileInfoCalls.Load())
	}
	if disp := recProxy.Header().Get("Content-Disposition"); !strings.Contains(disp, "video.mp4") {
		t.Fatalf("Content-Disposition = %q, want video.mp4", disp)
	}
	if cl := recProxy.Header().Get("Content-Length"); cl != "1024" {
		t.Fatalf("Content-Length = %q, want 1024", cl)
	}

	// 缓存已更新，后续直接 Resolve 不应再次调用 GetFileInfo
	res, err := svc.Resolve(context.Background(), 1, "f1", "TestPlayer/1.0", false, true)
	if err != nil {
		t.Fatalf("Resolve after backfill: %v", err)
	}
	if res.File.Name != "video.mp4" || res.File.Size != 1024 || drv.fileInfoCalls.Load() != 1 {
		t.Fatalf("expected cached backfilled metadata without extra GetFileInfo: file=%+v calls=%d", res.File, drv.fileInfoCalls.Load())
	}
}

func TestResolveDirectBackfillsMetadata(t *testing.T) {
	ctx := context.Background()
	c := cache.NewService(cache.Options{MaxItems: 100, MemLimit: 4 << 20})
	defer c.Close()

	// 直接调用 Resolve（如 embyproxy inferLitePanMediaInfo）在驱动省略 FileName/Size 时补齐 1 次 GetFileInfo
	drv := &redirectMetaDriver{mode: domain.DownloadRedirect}
	svc := NewService(driverexec.New(redirectMetaProvider{drv: drv}, nil), c)
	res, err := svc.Resolve(ctx, 1, "f1", "Emby/4.8", false, true)
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if got := drv.fileInfoCalls.Load(); got != 1 || res.File.Name != "video.mp4" || res.File.Size != 1024 {
		t.Fatalf("direct Resolve should backfill metadata once, calls=%d file=%+v", got, res.File)
	}
	// 再次 Resolve 命中缓存不再调用 GetFileInfo
	res, err = svc.Resolve(ctx, 1, "f1", "Emby/4.8", false, true)
	if err != nil {
		t.Fatalf("cached Resolve failed: %v", err)
	}
	if got := drv.fileInfoCalls.Load(); got != 1 || res.File.Name != "video.mp4" || res.File.Size != 1024 {
		t.Fatalf("cached Resolve should not re-fetch GetFileInfo, calls=%d file=%+v", got, res.File)
	}

	// 驱动已返回 FileName 和 Size 时，直接 Resolve 也无需 GetFileInfo
	withMetaDrv := &redirectMetaDriver{mode: domain.DownloadRedirect, linkName: "direct.mkv", linkSize: 4096}
	withMetaSvc := NewService(driverexec.New(redirectMetaProvider{drv: withMetaDrv}, nil), nil)
	res, err = withMetaSvc.Resolve(ctx, 1, "f1", "Emby/4.8", false, true)
	if err != nil {
		t.Fatalf("Resolve with driver metadata failed: %v", err)
	}
	if got := withMetaDrv.fileInfoCalls.Load(); got != 0 || res.File.Name != "direct.mkv" || res.File.Size != 4096 {
		t.Fatalf("driver metadata should avoid GetFileInfo, calls=%d file=%+v", got, res.File)
	}

	// WebDAV 302（playback=false）仍补调 GetFileInfo
	davDrv := &redirectMetaDriver{mode: domain.DownloadRedirect}
	davSvc := NewService(driverexec.New(redirectMetaProvider{drv: davDrv}, nil), nil)
	res, err = davSvc.Resolve(ctx, 1, "f1", "WebDAVClient", false, false)
	if err != nil {
		t.Fatalf("webdav redirect resolve failed: %v", err)
	}
	if got := davDrv.fileInfoCalls.Load(); got != 1 || res.File.Size != 1024 {
		t.Fatalf("WebDAV redirect should call GetFileInfo once and populate size, calls=%d size=%d", got, res.File.Size)
	}
}

func TestResolveHookTranscodePreservesLinkSizeAndStreamsSafely(t *testing.T) {
	transcodeBody := bytes.Repeat([]byte("x"), 512)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "transcode.mp4", (domain.FileItem{}).ModTime, bytes.NewReader(transcodeBody))
	}))
	defer upstream.Close()

	c := cache.NewService(cache.Options{MaxItems: 100, MemLimit: 4 << 20})
	defer c.Close()

	drv := &redirectMetaDriver{mode: domain.DownloadRedirect}
	svc := NewService(driverexec.New(redirectMetaProvider{drv: drv}, nil), c)
	svc.SetDownloadResolverHook(func(ctx context.Context, accountID int64, driverType, fileID, ua string, playback bool) (*domain.DownloadInfo, bool, error) {
		return &domain.DownloadInfo{
			URL:  upstream.URL,
			Mode: domain.DownloadRedirect,
			Size: 0,
		}, true, nil
	})

	// 直接 Resolve 应填充源文件 res.File 但不覆盖 res.Link.Size
	res, err := svc.Resolve(context.Background(), 1, "f1", "Player/1.0", false, true)
	if err != nil {
		t.Fatalf("Resolve hooked: %v", err)
	}
	if res.File.Name != "video.mp4" || res.File.Size != 1024 {
		t.Fatalf("expected source file metadata in res.File, got %+v", res.File)
	}
	if res.Link.Size != 0 {
		t.Fatalf("expected hooked res.Link.Size to remain 0, got %d", res.Link.Size)
	}

	// 进入 ActionStream (ForceProxy) 时不得用源文件大小 1024，而应探测转码流实际大小 512
	req := httptest.NewRequest(http.MethodHead, "/api/files/download?force_proxy=1", nil)
	req.Header.Set("User-Agent", "Player/1.0")
	rec := httptest.NewRecorder()
	if err := svc.ServeHTTP(rec, req, Request{AccountID: 1, FileID: "f1"}, Intent{ForceProxy: true}); err != nil {
		t.Fatalf("ServeHTTP hooked force_proxy: %v", err)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if cl := rec.Header().Get("Content-Length"); cl != "512" {
		t.Fatalf("transcode Content-Length = %q, want 512 (must not trust source size 1024)", cl)
	}
}
