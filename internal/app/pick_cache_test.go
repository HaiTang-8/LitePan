package app

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"litepan/internal/cache"
	"litepan/internal/eventbus"
	"litepan/internal/settings"
	"litepan/internal/store"
)

func TestPickCodeCacheIsolationAndMutationInvalidation(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	bus := eventbus.New(logger)

	coreCache := cache.NewService(cache.Options{MaxItems: 100, MemLimit: 4 << 20, Log: logger})
	defer coreCache.Close()
	cache.NewCleaner(coreCache, logger).Register(bus)

	pickCache := cache.NewService(cache.Options{MaxItems: pickCodeCacheMaxItems, MemLimit: pickCodeCacheMemLimit, Log: logger})
	defer pickCache.Close()
	registerPickCodeInvalidator(bus, pickCache)

	const accID int64 = 42
	storeAdapter := cachePickCodeStore{cache: pickCache, accountID: accID}
	storeAdapter.SetPickCode("f1", "pc_1")
	storeAdapter.SetPickCode("f2", "pc_2")
	storeAdapter.SetPickCode("f3", "pc_3")

	cache.SetAs(coreCache, cache.FileInfoKey(accID, "f1"), "meta", time.Hour)

	coreCache.ClearAll()
	coreCache.InvalidateAccount(accID)
	for id, want := range map[string]string{"f1": "pc_1", "f2": "pc_2", "f3": "pc_3"} {
		if got := storeAdapter.GetPickCode(id); got != want {
			t.Fatalf("after core cache clear/invalidate: %s pick_code = %q, want %q", id, got, want)
		}
	}

	bus.Publish(ctx, eventbus.FileMutated{AccountID: accID, Op: "rename", FileID: "f1"})
	bus.Publish(ctx, eventbus.FileMutated{AccountID: accID, Op: "move", FileIDs: []string{"f2"}})
	bus.Publish(ctx, eventbus.FileMutated{AccountID: accID, Op: "copy", FileID: "f3"})
	bus.Publish(ctx, eventbus.FileMutated{AccountID: accID, Op: "delete", FileID: "f1"})
	bus.Publish(ctx, eventbus.FileMutated{AccountID: accID, Op: "delete", FileIDs: []string{"f2"}})

	if err := bus.Close(ctx); err != nil {
		t.Fatalf("bus.Close: %v", err)
	}

	if got := storeAdapter.GetPickCode("f1"); got != "" {
		t.Fatalf("deleted f1 pick_code should be cleared, got %q", got)
	}
	if got := storeAdapter.GetPickCode("f2"); got != "" {
		t.Fatalf("deleted f2 pick_code should be cleared, got %q", got)
	}
	if got := storeAdapter.GetPickCode("f3"); got != "pc_3" {
		t.Fatalf("f3 pick_code should be preserved, got %q", got)
	}
}

func TestPickCodeCacheRenamePreservesPickCode(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	bus := eventbus.New(logger)

	pickCache := cache.NewService(cache.Options{MaxItems: pickCodeCacheMaxItems, MemLimit: pickCodeCacheMemLimit, Log: logger})
	defer pickCache.Close()
	registerPickCodeInvalidator(bus, pickCache)

	storeAdapter := cachePickCodeStore{cache: pickCache, accountID: 9}
	storeAdapter.SetPickCode("f_keep", "pc_keep")

	bus.Publish(ctx, eventbus.FileMutated{AccountID: 9, Op: "rename", FileID: "f_keep"})
	if err := bus.Close(ctx); err != nil {
		t.Fatalf("bus.Close: %v", err)
	}
	if got := storeAdapter.GetPickCode("f_keep"); got != "pc_keep" {
		t.Fatalf("rename should keep pick_code, got %q", got)
	}
}

func TestPickCodeCachePersistsInIsolatedDirectory(t *testing.T) {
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
	if err := repos.Configs.Set(ctx, settings.KeyCachePersistenceEnabled, "true"); err != nil {
		t.Fatal(err)
	}
	setSvc, err := settings.New(ctx, repos.Configs)
	if err != nil {
		t.Fatal(err)
	}

	dataDir := t.TempDir()
	coreCache := cache.NewService(cache.Options{MaxItems: 100, MemLimit: 4 << 20})
	defer coreCache.Close()
	pickCache := cache.NewService(cache.Options{MaxItems: pickCodeCacheMaxItems, MemLimit: pickCodeCacheMemLimit})
	defer pickCache.Close()

	cachePickCodeStore{cache: pickCache, accountID: 5}.SetPickCode("f77", "pc_77")
	snapshotCacheOnShutdown(coreCache, pickCache, setSvc, dataDir)

	pickSnapshot := filepath.Join(dataDir, "cache", "pickcodes", "cache_data.json")
	if _, err := os.Stat(pickSnapshot); err != nil {
		t.Fatalf("expected isolated pickcodes snapshot at %s: %v", pickSnapshot, err)
	}

	restoredCore := cache.NewService(cache.Options{MaxItems: 100, MemLimit: 4 << 20})
	defer restoredCore.Close()
	restoredPick := cache.NewService(cache.Options{MaxItems: pickCodeCacheMaxItems, MemLimit: pickCodeCacheMemLimit})
	defer restoredPick.Close()

	initCachePersistence(restoredCore, restoredPick, setSvc, dataDir)
	if got := (cachePickCodeStore{cache: restoredPick, accountID: 5}).GetPickCode("f77"); got != "pc_77" {
		t.Fatalf("restored pick_code = %q, want pc_77", got)
	}
}
