package cache

import (
	"testing"
	"time"

	"litepan/internal/domain"
)

func TestSnapshotPersistsStringPickCodeAndSurvivesAccountInvalidation(t *testing.T) {
	dir := t.TempDir()
	svc := NewService(Options{MaxItems: 100, MemLimit: 4 << 20})
	defer svc.Close()

	pickKey := PickCodeKey(7, "file_99")
	infoKey := FileInfoKey(7, "file_99")
	SetAs(svc, pickKey, "pick_xyz", 24*time.Hour)
	SetAs(svc, infoKey, domain.FileItem{ID: "file_99", Name: "demo.mp4", Size: 100}, 24*time.Hour)

	if err := svc.SaveSnapshot(dir); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	restored := NewService(Options{MaxItems: 100, MemLimit: 4 << 20})
	defer restored.Close()
	n, err := restored.LoadSnapshot(dir)
	if err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	if n != 2 {
		t.Fatalf("loaded = %d, want 2", n)
	}
	got, ok := GetAs[string](restored, pickKey)
	if !ok || got != "pick_xyz" {
		t.Fatalf("restored value = (%q, %v), want (pick_xyz, true)", got, ok)
	}

	restored.InvalidateAccount(7)
	if _, ok := GetAs[domain.FileItem](restored, infoKey); ok {
		t.Fatal("FileInfoKey should be invalidated on account invalidation")
	}
	if got, ok := GetAs[string](restored, pickKey); !ok || got != "pick_xyz" {
		t.Fatalf("PickCodeKey should survive volatile account invalidation, got (%q, %v)", got, ok)
	}

	restored.InvalidateAccountType(7, TypePickCode)
	if _, ok := GetAs[string](restored, pickKey); ok {
		t.Fatal("PickCodeKey should be invalidated when explicitly targeting TypePickCode")
	}
}

func TestEstimatePayloadStringDirectLength(t *testing.T) {
	if got := estimatePayload("abc"); got != 3 {
		t.Fatalf("estimatePayload(%q) = %d, want 3 (should not fall through to json.Marshal)", "abc", got)
	}
	if got := estimatePayload(""); got != 0 {
		t.Fatalf("estimatePayload(%q) = %d, want 0", "", got)
	}
}
