package apikey

import (
	"context"
	"testing"
	"time"

	"litepan/internal/domain"
)

type memApiKeyRepo struct {
	nextID int64
	byID   map[int64]*domain.ApiKey
	byHash map[string]*domain.ApiKey
}

func newMemApiKeyRepo() *memApiKeyRepo {
	return &memApiKeyRepo{
		byID:   make(map[int64]*domain.ApiKey),
		byHash: make(map[string]*domain.ApiKey),
	}
}

func (r *memApiKeyRepo) List(context.Context) ([]*domain.ApiKey, error) {
	out := make([]*domain.ApiKey, 0, len(r.byID))
	for _, row := range r.byID {
		copy := *row
		out = append(out, &copy)
	}
	return out, nil
}

func (r *memApiKeyRepo) Get(_ context.Context, id int64) (*domain.ApiKey, error) {
	row, ok := r.byID[id]
	if !ok {
		return nil, domain.Errf(domain.CodeNotFound)
	}
	copy := *row
	return &copy, nil
}

func (r *memApiKeyRepo) GetByHash(_ context.Context, keyHash string) (*domain.ApiKey, error) {
	row, ok := r.byHash[keyHash]
	if !ok {
		return nil, domain.Errf(domain.CodeNotFound)
	}
	copy := *row
	return &copy, nil
}

func (r *memApiKeyRepo) Count(context.Context) (int, error) {
	return len(r.byID), nil
}

func (r *memApiKeyRepo) Create(_ context.Context, key *domain.ApiKey) (int64, error) {
	r.nextID++
	now := time.Now().UTC()
	copy := *key
	copy.ID = r.nextID
	copy.CreatedAt = now
	copy.UpdatedAt = now
	r.byID[copy.ID] = &copy
	r.byHash[copy.KeyHash] = &copy
	return copy.ID, nil
}

func (r *memApiKeyRepo) Update(_ context.Context, key *domain.ApiKey) error {
	old, ok := r.byID[key.ID]
	if !ok {
		return domain.Errf(domain.CodeNotFound)
	}
	delete(r.byHash, old.KeyHash)
	copy := *key
	copy.UpdatedAt = time.Now().UTC()
	r.byID[copy.ID] = &copy
	r.byHash[copy.KeyHash] = &copy
	return nil
}

func (r *memApiKeyRepo) Delete(_ context.Context, id int64) error {
	old, ok := r.byID[id]
	if !ok {
		return domain.Errf(domain.CodeNotFound)
	}
	delete(r.byID, id)
	delete(r.byHash, old.KeyHash)
	return nil
}

func (r *memApiKeyRepo) TouchLastUsed(_ context.Context, id int64, at time.Time) error {
	if row, ok := r.byID[id]; ok {
		row.LastUsedAt = at
	}
	return nil
}

func assertErrorCode(t *testing.T, err error, want domain.ErrorCode) {
	t.Helper()
	if want == "" {
		if err != nil {
			t.Fatalf("期望成功，但返回错误: %v", err)
		}
		return
	}
	ae, ok := domain.AsAppError(err)
	if !ok || ae.Code != want {
		t.Fatalf("错误码不符: got=%v, want=%s", err, want)
	}
}

func TestApiKeyTypeIsolationAndLifecycle(t *testing.T) {
	ctx := context.Background()
	repo := newMemApiKeyRepo()
	svc := New(Options{Repo: repo})

	taskKey, err := svc.Create(ctx, CreateInput{Name: "任务", KeyType: domain.ApiKeyTypeTask})
	if err != nil {
		t.Fatalf("创建 task key 失败: %v", err)
	}
	readonlyKey, err := svc.Create(ctx, CreateInput{Name: "只读", KeyType: domain.ApiKeyTypeReadonly})
	if err != nil {
		t.Fatalf("创建 readonly key 失败: %v", err)
	}
	offlineKey, err := svc.Create(ctx, CreateInput{Name: "离线", KeyType: domain.ApiKeyTypeOffline})
	if err != nil {
		t.Fatalf("创建 offline key 失败: %v", err)
	}
	if offlineKey.KeyType != domain.ApiKeyTypeOffline {
		t.Fatalf("offline key 类型异常: %+v", offlineKey)
	}
	if _, err := svc.Create(ctx, CreateInput{Name: "非法", KeyType: "admin"}); err == nil {
		t.Fatal("非法 key_type 应被拒绝")
	}

	disabledKey, err := svc.Create(ctx, CreateInput{
		Name:    "禁用离线",
		KeyType: domain.ApiKeyTypeOffline,
		Status:  domain.ApiKeyStatusDisabled,
	})
	if err != nil {
		t.Fatalf("创建禁用 key 失败: %v", err)
	}
	expiredKey, err := svc.Create(ctx, CreateInput{
		Name:    "过期离线",
		KeyType: domain.ApiKeyTypeOffline,
		Status:  domain.ApiKeyStatusActive,
	})
	if err != nil {
		t.Fatalf("创建过期 key 失败: %v", err)
	}
	row, err := repo.Get(ctx, expiredKey.ID)
	if err != nil {
		t.Fatal(err)
	}
	row.ExpiresAt = time.Now().UTC().Add(-time.Minute)
	if err := repo.Update(ctx, row); err != nil {
		t.Fatal(err)
	}

	t.Run("ValidateTask 仅放行 task", func(t *testing.T) {
		if _, err := svc.ValidateTask(ctx, taskKey.Key); err != nil {
			t.Fatalf("task key 应通过 ValidateTask: %v", err)
		}
		_, err := svc.ValidateTask(ctx, readonlyKey.Key)
		assertErrorCode(t, err, domain.CodePermissionDenied)
		_, err = svc.ValidateTask(ctx, offlineKey.Key)
		assertErrorCode(t, err, domain.CodePermissionDenied)
	})

	t.Run("ValidateReadonly 仅放行 readonly", func(t *testing.T) {
		assertErrorCode(t, svc.ValidateReadonly(ctx, readonlyKey.Key), "")
		assertErrorCode(t, svc.ValidateReadonly(ctx, taskKey.Key), domain.CodePermissionDenied)
		assertErrorCode(t, svc.ValidateReadonly(ctx, offlineKey.Key), domain.CodePermissionDenied)
		assertErrorCode(t, svc.ValidateReadonly(ctx, PrefixAPI+"unknown"), domain.CodeAdminAuthRequired)
		assertErrorCode(t, svc.ValidateReadonly(ctx, PrefixStrm+"test"), domain.CodeAdminAuthRequired)
		assertErrorCode(t, svc.ValidateReadonly(ctx, ""), domain.CodeAdminAuthRequired)
	})

	t.Run("ValidateOffline 仅放行 offline 并校验状态与有效期", func(t *testing.T) {
		assertErrorCode(t, svc.ValidateOffline(ctx, offlineKey.Key), "")
		assertErrorCode(t, svc.ValidateOffline(ctx, taskKey.Key), domain.CodePermissionDenied)
		assertErrorCode(t, svc.ValidateOffline(ctx, readonlyKey.Key), domain.CodePermissionDenied)
		assertErrorCode(t, svc.ValidateOffline(ctx, disabledKey.Key), domain.CodePermissionDenied)
		assertErrorCode(t, svc.ValidateOffline(ctx, expiredKey.Key), domain.CodePermissionDenied)
		assertErrorCode(t, svc.ValidateOffline(ctx, PrefixAPI+"missing"), domain.CodeAdminAuthRequired)
		assertErrorCode(t, svc.ValidateOffline(ctx, PrefixStrm+"test"), domain.CodeAdminAuthRequired)
		assertErrorCode(t, svc.ValidateOffline(ctx, ""), domain.CodeAdminAuthRequired)
	})

	t.Run("ValidateReadAccess 同时放行 readonly 与 offline", func(t *testing.T) {
		assertErrorCode(t, svc.ValidateReadAccess(ctx, readonlyKey.Key), "")
		assertErrorCode(t, svc.ValidateReadAccess(ctx, offlineKey.Key), "")
		assertErrorCode(t, svc.ValidateReadAccess(ctx, taskKey.Key), domain.CodePermissionDenied)
		assertErrorCode(t, svc.ValidateReadAccess(ctx, disabledKey.Key), domain.CodePermissionDenied)
		assertErrorCode(t, svc.ValidateReadAccess(ctx, expiredKey.Key), domain.CodePermissionDenied)
		assertErrorCode(t, svc.ValidateReadAccess(ctx, PrefixAPI+"missing"), domain.CodeAdminAuthRequired)
		assertErrorCode(t, svc.ValidateReadAccess(ctx, PrefixStrm+"test"), domain.CodeAdminAuthRequired)
	})

	t.Run("校验通过更新 LastUsedAt 且支持 Update 切换为 offline", func(t *testing.T) {
		got, err := repo.Get(ctx, offlineKey.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.LastUsedAt.IsZero() {
			t.Fatal("校验通过后应更新 LastUsedAt")
		}
		newType := domain.ApiKeyTypeOffline
		updated, err := svc.Update(ctx, taskKey.ID, UpdateInput{KeyType: &newType})
		if err != nil || updated.KeyType != domain.ApiKeyTypeOffline {
			t.Fatalf("更新 Key 类型为 offline 失败: view=%+v err=%v", updated, err)
		}
		assertErrorCode(t, svc.ValidateOffline(ctx, taskKey.Key), "")
	})
}
