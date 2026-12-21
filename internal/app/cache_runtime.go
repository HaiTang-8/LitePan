package app

import (
	"path/filepath"
	"time"

	"litepan/internal/cache"
	"litepan/internal/settings"
)

func cacheDir(dataDir string) string {
	return filepath.Join(dataDir, "cache")
}

func pickCodeCacheDir(dataDir string) string {
	return filepath.Join(cacheDir(dataDir), "pickcodes")
}

func initCachePersistence(cacheSvc, pickCacheSvc *cache.Service, set *settings.Service, dataDir string) {
	if set == nil {
		return
	}
	if set.Bool(settings.KeyCachePersistenceEnabled) {
		if cacheSvc != nil {
			_, _ = cacheSvc.LoadSnapshot(cacheDir(dataDir))
		}
		if pickCacheSvc != nil {
			_, _ = pickCacheSvc.LoadSnapshot(pickCodeCacheDir(dataDir))
		}
	}
	applyCacheRuntime(cacheSvc, pickCacheSvc, set, dataDir)
}

func applyCacheRuntime(cacheSvc, pickCacheSvc *cache.Service, set *settings.Service, dataDir string) {
	if set == nil {
		return
	}
	enabled := set.Bool(settings.KeyCachePersistenceEnabled)
	interval := time.Duration(set.Int(settings.KeyCachePersistenceIntervalMin)) * time.Minute
	if cacheSvc != nil {
		cacheSvc.ApplyLimits(
			set.Int(settings.KeyCacheMaxItems),
			int64(set.Int(settings.KeyCacheMemoryLimitMB))*1024*1024,
		)
		cacheSvc.ConfigurePersistence(enabled, cacheDir(dataDir), interval)
	}
	if pickCacheSvc != nil {
		pickCacheSvc.ConfigurePersistence(enabled, pickCodeCacheDir(dataDir), interval)
	}
}

func snapshotCacheOnShutdown(cacheSvc, pickCacheSvc *cache.Service, set *settings.Service, dataDir string) {
	if set == nil || !set.Bool(settings.KeyCachePersistenceEnabled) {
		return
	}
	if cacheSvc != nil {
		_ = cacheSvc.SaveSnapshot(cacheDir(dataDir))
	}
	if pickCacheSvc != nil {
		_ = pickCacheSvc.SaveSnapshot(pickCodeCacheDir(dataDir))
	}
}

func settingsTouchesCache(changed map[string]string) bool {
	keys := []string{
		settings.KeyCacheEnabled,
		settings.KeyCacheTTL,
		settings.KeyCacheMaxItems,
		settings.KeyCacheMemoryLimitMB,
		settings.KeyCachePersistenceEnabled,
		settings.KeyCachePersistenceIntervalMin,
	}
	for _, k := range keys {
		if _, ok := changed[k]; ok {
			return true
		}
	}
	return false
}
