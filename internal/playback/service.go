package playback

import (
	"context"
	"log/slog"
	"net/http"
	"net/url"

	"litepan/internal/cache"
	"litepan/internal/core/driverexec"
	"litepan/internal/domain"
	"litepan/internal/driver"
)

type Service struct {
	exec           *driverexec.Executor
	cache          *cache.Service
	clientHTTP1    *http.Client
	clientH2       *http.Client
	rangeLimits    accountRangeLimiter
	transferLimits accountRangeLimiter
	resolveHook    DownloadResolverHook
	log            *slog.Logger
}

// DownloadResolverHook 允许外部插件在驱动解析前接管下载直链。
// 返回 handled=true 时使用返回的 DownloadInfo；handled=false 时回落驱动默认解析。
// playback 为 true 表示本次解析用于“播放/流式”（可接受转码直链），false 表示字节级读取（必须源文件）。
type DownloadResolverHook func(ctx context.Context, accountID int64, driverType, fileID, ua string, playback bool) (*domain.DownloadInfo, bool, error)

func NewService(exec *driverexec.Executor, c *cache.Service) *Service {
	return &Service{
		exec:        exec,
		cache:       c,
		clientHTTP1: &http.Client{Transport: newUpstreamTransport(false), CheckRedirect: stripRedirectReferer},
		clientH2:    &http.Client{Transport: newUpstreamTransport(true), CheckRedirect: stripRedirectReferer},
	}
}

// SetDownloadResolverHook 注入下载解析接管钩子，仅在服务启动前调用一次。
func (s *Service) SetDownloadResolverHook(h DownloadResolverHook) {
	s.resolveHook = h
}

// SetLogger 注入日志器；未注入时不记日志。
func (s *Service) SetLogger(log *slog.Logger) {
	s.log = log
}

// logAction 在 debug 级别记录本次播放的交付方式。
// 「交给播放层处理」不等于「由 LitePan 中转字节」：是否 302 取决于账号的下载模式，
// 排查播放问题时必须能看到最终动作。只记目标 host，直链里带签名/token，不能进日志。
// user_agent 用于分辨是哪个播放器回来取的流（直读约定下这一步是否发生是分水岭）。
func (s *Service) logAction(action string, mode domain.DownloadMode, rawURL string, r *http.Request) {
	if s == nil || s.log == nil {
		return
	}
	host := ""
	if u, err := url.Parse(rawURL); err == nil {
		host = u.Host
	}
	modeName := "proxy"
	if mode == domain.DownloadRedirect {
		modeName = "redirect"
	}
	rangeHeader := r.Header.Get("Range")
	if len(rangeHeader) > 256 {
		rangeHeader = rangeHeader[:256] + "..."
	}
	s.log.Debug("播放请求交付方式", "action", action, "mode", modeName, "target_host", host,
		"user_agent", r.UserAgent(), "method", r.Method, "range", rangeHeader)
}

func stripRedirectReferer(req *http.Request, via []*http.Request) error {
	if len(via) == 0 {
		return nil
	}
	prev := via[len(via)-1]
	if prev.URL.Host != req.URL.Host || prev.URL.Scheme != req.URL.Scheme {
		req.Header.Del("Referer")
	}
	return nil
}

type Request struct {
	AccountID int64
	FileID    string
}

func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request, req Request, intent Intent) error {
	if err := s.exec.Check(r.Context(), req.AccountID); err != nil {
		return err
	}
	ua := r.UserAgent()
	playback := intent.allowsPlaybackResolve()
	needMeta := intent.ForceProxy || !playback
	res, err := s.resolve(r.Context(), req.AccountID, req.FileID, ua, false, playback, needMeta)
	if err != nil {
		return err
	}
	if res.File.IsDir {
		return domain.Errorf(domain.CodeValidation, "不能下载目录")
	}
	action := PickAction(res.Mode, res.Link, intent)
	if action == ActionRedirect {
		s.logAction("redirect", res.Mode, res.Link.URL, r)
		writeRedirect(w, r, res, intent)
		return nil
	}
	if needsFileMeta(res) {
		key := cache.DownloadURLKey(req.AccountID, req.FileID, resolveCacheVariant(ua, playback))
		res, err = s.ensureFileMeta(r.Context(), req.AccountID, req.FileID, key, res)
		if err != nil {
			return err
		}
		if res.File.IsDir {
			return domain.Errorf(domain.CodeValidation, "不能下载目录")
		}
	}
	name := intent.FileName
	if name == "" {
		name = res.File.Name
	}
	s.logAction("stream", res.Mode, res.Link.URL, r)
	return s.serveStream(w, r, req, res, name, ua, intent)
}

func (s *Service) Resolve(ctx context.Context, accountID int64, fileID, ua string, refresh, playback bool) (Resolved, error) {
	return s.resolve(ctx, accountID, fileID, ua, refresh, playback, true)
}

func (s *Service) resolve(ctx context.Context, accountID int64, fileID, ua string, refresh, playback, needFileMeta bool) (Resolved, error) {
	if s.cache == nil {
		return s.resolveFresh(ctx, accountID, fileID, ua, playback, needFileMeta)
	}

	key := cache.DownloadURLKey(accountID, fileID, resolveCacheVariant(ua, playback))
	if refresh {
		s.cache.InvalidateKey(key)
	} else if res, ok := cache.GetAs[Resolved](s.cache, key); ok {
		if needFileMeta && needsFileMeta(res) {
			return s.ensureFileMeta(ctx, accountID, fileID, key, res)
		}
		return res, nil
	}

	res, err := cache.CoalesceAs[Resolved](ctx, s.cache, key, func(callCtx context.Context) (Resolved, error) {
		if !refresh {
			if cached, ok := cache.GetAs[Resolved](s.cache, key); ok {
				return cached, nil
			}
		}
		fresh, err := s.resolveFresh(callCtx, accountID, fileID, ua, playback, needFileMeta)
		if err != nil {
			return Resolved{}, err
		}
		ttl := fresh.Link.Expiration
		if ttl <= 0 {
			ttl = defaultLinkTTL
		}
		cache.SetAs(s.cache, key, fresh, ttl)
		return fresh, nil
	})
	if err != nil {
		return Resolved{}, err
	}
	if needFileMeta && needsFileMeta(res) {
		return s.ensureFileMeta(ctx, accountID, fileID, key, res)
	}
	return res, nil
}

// resolveCacheVariant 将播放直链与原始文件直链隔离，避免同一 UA 的缓存串用。
func resolveCacheVariant(ua string, playback bool) string {
	if playback {
		return ua + "\x00playback"
	}
	return ua + "\x00original"
}

func needsFileMeta(res Resolved) bool {
	return !res.FileMetaFetched && (res.File.Name == "" || res.File.Size <= 0)
}

func (s *Service) ensureFileMeta(ctx context.Context, accountID int64, fileID, key string, res Resolved) (Resolved, error) {
	if !needsFileMeta(res) {
		return res, nil
	}
	load := func(callCtx context.Context) (Resolved, error) {
		if s.cache != nil && key != "" {
			if cached, ok := cache.GetAs[Resolved](s.cache, key); ok && !needsFileMeta(cached) {
				return cached, nil
			}
		}
		updated := res
		err := s.exec.Run(callCtx, accountID, func(drv driver.Driver) error {
			if info, ok := drv.(driver.InfoGetter); ok {
				got, err := info.GetFileInfo(callCtx, fileID)
				if err != nil {
					return err
				}
				if got != nil {
					updated.File = *got
				}
				if updated.File.Size <= 0 && updated.Link.Size > 0 {
					updated.File.Size = updated.Link.Size
				}
				if updated.File.Name == "" && updated.Link.FileName != "" {
					updated.File.Name = updated.Link.FileName
				}
			}
			updated.FileMetaFetched = true
			return nil
		})
		if err != nil {
			return Resolved{}, err
		}
		if s.cache != nil && key != "" {
			if latest, ok := cache.GetAs[Resolved](s.cache, key); ok && latest.Link.URL != updated.Link.URL {
				if latest.FileMetaFetched {
					return latest, nil
				}
				latest.File = updated.File
				latest.FileMetaFetched = true
				updated = latest
			}
			ttl, ok := s.cache.RemainingTTL(key)
			if !ok || ttl <= 0 {
				ttl = updated.Link.Expiration
				if ttl <= 0 {
					ttl = defaultLinkTTL
				}
			}
			cache.SetAs(s.cache, key, updated, ttl)
		}
		return updated, nil
	}
	if s.cache == nil || key == "" {
		return load(ctx)
	}
	return cache.CoalesceAs[Resolved](ctx, s.cache, key+"\x00meta", load)
}

func (s *Service) resolveFresh(ctx context.Context, accountID int64, fileID, ua string, playback, needFileMeta bool) (Resolved, error) {
	var res Resolved
	err := s.exec.Run(ctx, accountID, func(drv driver.Driver) error {
		file := domain.FileItem{ID: fileID}
		var link *domain.DownloadInfo
		hooked := false
		if s.resolveHook != nil {
			if info, handled, err := s.resolveHook(ctx, accountID, drv.Config().Name, fileID, ua, playback); handled {
				if err != nil {
					return err
				}
				link = info
				hooked = true
			}
		}
		if link == nil {
			dl, err := driverexec.Require[driver.Downloader](drv)
			if err != nil {
				return err
			}
			got, err := dl.ResolveDownload(ctx, driver.DownloadRequest{FileID: fileID, UA: ua})
			if err != nil {
				return err
			}
			link = got
		}
		if link.URL == "" && link.LocalPath == "" && !link.ForceProxy {
			return domain.Errorf(domain.CodeDriverError, "驱动未返回下载地址")
		}
		if file.Size <= 0 && link.Size > 0 {
			file.Size = link.Size
		}
		if file.Name == "" && link.FileName != "" {
			file.Name = link.FileName
		}
		fileMetaFetched := file.Name != "" && file.Size > 0
		shouldFetchMeta := needFileMeta || link.Mode != domain.DownloadRedirect || link.ForceProxy
		if shouldFetchMeta && !fileMetaFetched {
			if info, ok := drv.(driver.InfoGetter); ok {
				got, err := info.GetFileInfo(ctx, fileID)
				if err != nil {
					return err
				}
				if got != nil {
					file = *got
				}
				if file.Size <= 0 && link.Size > 0 {
					file.Size = link.Size
				}
				if file.Name == "" && link.FileName != "" {
					file.Name = link.FileName
				}
			}
			fileMetaFetched = true
		}
		mode := link.Mode
		if mode == domain.DownloadRedirect && link.ForceProxy {
			mode = domain.DownloadProxy
		}
		res = Resolved{
			File:            file,
			Link:            *link,
			Mode:            mode,
			FileMetaFetched: fileMetaFetched,
			Hooked:          hooked,
		}
		return nil
	})
	return res, err
}

func (s *Service) InvalidateAccount(accountID int64) {
	if s.cache != nil {
		s.cache.InvalidateAccountType(accountID, cache.TypeDownloadURL)
	}
}

func (s *Service) InvalidateAll() {
	if s.cache != nil {
		s.cache.InvalidatePrefix(string(cache.TypeDownloadURL) + ":")
	}
}
