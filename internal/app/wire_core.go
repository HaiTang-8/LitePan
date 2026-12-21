package app

import (
	"context"
	"fmt"
	"strings"
	"time"

	"litepan/internal/auth"
	"litepan/internal/cache"
	"litepan/internal/config"
	"litepan/internal/core/driverexec"
	"litepan/internal/driver"
	"litepan/internal/eventbus"
	"litepan/internal/logx"
	"litepan/internal/settings"
	"litepan/pkg/secretkey"
)

const (
	pickCodeCacheMaxItems = 100_000
	pickCodeCacheMemLimit = 64 * 1024 * 1024
)

type coreBundle struct {
	bus       *eventbus.Bus
	cache     *cache.Service
	pickCache *cache.Service
	drivers   *driver.Manager
	auth      *auth.Service
	sched     *auth.Scheduler
	exec      *driverexec.Executor
	listHits  *cache.HitTracker
	secret    []byte
}

func wireCore(ctx context.Context, cfg config.Config, logs *logx.Manager, st *storeBundle) (*coreBundle, error) {
	bus := eventbus.New(logs.For(logx.ModuleSystem))
	cacheSvc := cache.NewService(cache.Options{
		MaxItems: st.settings.Int(settings.KeyCacheMaxItems),
		MemLimit: int64(st.settings.Int(settings.KeyCacheMemoryLimitMB)) * 1024 * 1024,
		Log:      logs.For(logx.ModuleCache),
	})
	cache.NewCleaner(cacheSvc, logs.For(logx.ModuleCache)).Register(bus)

	pickCacheSvc := cache.NewService(cache.Options{
		MaxItems: pickCodeCacheMaxItems,
		MemLimit: pickCodeCacheMemLimit,
		Log:      logs.For(logx.ModuleCache),
	})
	registerPickCodeInvalidator(bus, pickCacheSvc)

	mgr := driver.NewManager(st.store.Accounts, st.store.AuthStates, st.store.Configs, logs.For(logx.ModuleDriver))
	mgr.SetPickCodeStoreFactory(func(accountID int64) driver.PickCodeStore {
		return cachePickCodeStore{cache: pickCacheSvc, accountID: accountID}
	})
	authSvc := auth.NewService(auth.Options{
		Accounts:   st.store.Accounts,
		AuthStates: st.store.AuthStates,
		Drivers:    mgr,
		Bus:        bus,
		Log:        logs.For(logx.ModuleAuth),
		ActiveEnabled: func() bool {
			return st.settings.Bool(settings.KeyAuthActiveRefresh)
		},
	})
	if err := authSvc.LoadManagedAccounts(ctx); err != nil {
		return nil, fmt.Errorf("load auth accounts: %w", err)
	}

	initCachePersistence(cacheSvc, pickCacheSvc, st.settings, cfg.DataDir)

	secret, err := secretkey.LoadOrCreate(cfg.DataDir)
	if err != nil {
		return nil, fmt.Errorf("load secret key: %w", err)
	}

	return &coreBundle{
		bus:       bus,
		cache:     cacheSvc,
		pickCache: pickCacheSvc,
		drivers:   mgr,
		auth:      authSvc,
		sched:     auth.NewScheduler(authSvc, logs.For(logx.ModuleAuth)),
		exec:      driverexec.New(mgr, authSvc.Gate()),
		listHits:  cache.NewHitTracker(),
		secret:    secret,
	}, nil
}

func registerPickCodeInvalidator(bus *eventbus.Bus, pickCache *cache.Service) {
	if bus == nil || pickCache == nil {
		return
	}
	eventbus.Subscribe(bus, func(_ context.Context, e eventbus.FileMutated) {
		if e.Op != "delete" || e.AccountID <= 0 {
			return
		}
		for _, id := range e.FileIDs {
			if id = strings.TrimSpace(id); id != "" {
				pickCache.InvalidateKey(cache.PickCodeKey(e.AccountID, id))
			}
		}
		if id := strings.TrimSpace(e.FileID); id != "" {
			pickCache.InvalidateKey(cache.PickCodeKey(e.AccountID, id))
		}
	})
}

const pickCodeCacheTTL = 30 * 24 * time.Hour

type cachePickCodeStore struct {
	cache     *cache.Service
	accountID int64
}

func (s cachePickCodeStore) GetPickCode(fileID string) string {
	if s.cache == nil || fileID == "" {
		return ""
	}
	pc, _ := cache.GetAs[string](s.cache, cache.PickCodeKey(s.accountID, fileID))
	return pc
}

func (s cachePickCodeStore) SetPickCode(fileID, pickCode string) {
	if s.cache == nil || fileID == "" || pickCode == "" {
		return
	}
	cache.SetAs(s.cache, cache.PickCodeKey(s.accountID, fileID), pickCode, pickCodeCacheTTL)
}

func (s cachePickCodeStore) DeletePickCode(fileID string) {
	if s.cache == nil || fileID == "" {
		return
	}
	s.cache.InvalidateKey(cache.PickCodeKey(s.accountID, fileID))
}
