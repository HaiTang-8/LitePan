package strm

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"litepan/internal/core/driverexec"
	"litepan/internal/domain"
	"litepan/internal/file"
)

func TestScanTaskCollectsChangesWithoutFullSyncFalsePositives(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	drv := &metadataTestDriver{
		items: map[string][]domain.FileItem{
			"library": {
				{ID: "dir-movie", Name: "沙丘2 (2024)", IsDir: true},
				{ID: "flat-1", Name: "平铺电影.mkv", Size: 2048},
			},
			"dir-movie": {
				{ID: "m-1", Name: "沙丘2.mkv", Size: 4096},
			},
		},
	}
	files := file.NewService(driverexec.New(metadataTestProvider{drv: drv}, nil), nil, nil, nil, nil, nil)
	task := &domain.StrmTask{
		ID:           1,
		AccountID:    1,
		ParentID:     "library",
		GroupDir:     "电影",
		OutputFolder: "国产",
		Recursive:    true,
		ScanMode:     domain.StrmScanModeFullSync,
	}
	deps := ScanDeps{
		Files:    files,
		StrmDir:  root,
		BaseURL:  "http://litepan.test",
		Token:    "tok-1",
		Settings: ScanSettings{DefaultExtensions: "mkv"},
	}

	first, err := ScanTask(context.Background(), task, deps, domain.StrmRunModeFull)
	if err != nil {
		t.Fatalf("首次扫描失败: %v", err)
	}
	if len(first.Changes) != 2 {
		t.Fatalf("首次扫描应记录 2 个新建路径，实际: %+v", first.Changes)
	}
	for _, ch := range first.Changes {
		if ch.UpdateType != PathChangeCreated || ch.TaskRelDir != "电影/国产" {
			t.Fatalf("首次扫描变动字段异常: %+v", ch)
		}
	}

	// 全量同步未发生任何实际变动时，即使重写文件也不应误报变动路径。
	second, err := ScanTask(context.Background(), task, deps, domain.StrmRunModeFull)
	if err != nil {
		t.Fatalf("二次全量扫描失败: %v", err)
	}
	if len(second.Changes) != 0 {
		t.Fatalf("未变化的 full_sync 不应产生变动路径，实际: %+v", second.Changes)
	}

	// 变更 baseURL 导致内容变化时，应记录 Modified。
	deps.BaseURL = "http://litepan-new.test"
	third, err := ScanTask(context.Background(), task, deps, domain.StrmRunModeFull)
	if err != nil {
		t.Fatalf("变更 URL 扫描失败: %v", err)
	}
	if len(third.Changes) != 2 {
		t.Fatalf("URL 变更应记录 2 个更新路径，实际: %+v", third.Changes)
	}
	for _, ch := range third.Changes {
		if ch.UpdateType != PathChangeModified {
			t.Fatalf("URL 变更应为 Modified，实际: %+v", ch)
		}
	}
}

func TestScanCleanupCollectsRemovedDirAndSurvivingParent(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	drv := &metadataTestDriver{
		items: map[string][]domain.FileItem{
			"library": {
				{ID: "show", Name: "三体", IsDir: true},
				{ID: "movie", Name: "旧电影", IsDir: true},
			},
			"show": {
				{ID: "s1", Name: "Season 1", IsDir: true},
				{ID: "s2", Name: "Season 2", IsDir: true},
			},
			"s1":    {{ID: "e1", Name: "S01E01.mkv", Size: 1024}},
			"s2":    {{ID: "e2", Name: "S02E01.mkv", Size: 1024}},
			"movie": {{ID: "m1", Name: "旧电影.mkv", Size: 1024}},
		},
	}
	files := file.NewService(driverexec.New(metadataTestProvider{drv: drv}, nil), nil, nil, nil, nil, nil)
	task := &domain.StrmTask{
		ID:           2,
		AccountID:    1,
		ParentID:     "library",
		OutputFolder: "剧集",
		Recursive:    true,
		ScanMode:     domain.StrmScanModeIncrementalUpdate,
	}
	deps := ScanDeps{
		Files:    files,
		StrmDir:  root,
		BaseURL:  "http://litepan.test",
		Token:    "tok-2",
		Settings: ScanSettings{DefaultExtensions: "mkv"},
	}

	if _, err := ScanTask(context.Background(), task, deps, domain.StrmRunModeFull); err != nil {
		t.Fatalf("初始扫描失败: %v", err)
	}

	// 删除 Season 2（父目录「三体」仍在）以及整个「旧电影」（父目录是任务根「剧集」）
	drv.items["show"] = []domain.FileItem{{ID: "s1", Name: "Season 1", IsDir: true}}
	drv.items["library"] = []domain.FileItem{{ID: "show", Name: "三体", IsDir: true}}
	delete(drv.items, "s2")
	delete(drv.items, "movie")

	res, err := ScanTask(context.Background(), task, deps, domain.StrmRunModeFull)
	if err != nil {
		t.Fatalf("清理扫描失败: %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(root, "剧集", "三体", "Season 2")); !os.IsNotExist(statErr) {
		t.Fatalf("Season 2 目录应已被清理: %v", statErr)
	}

	got := make(map[string]PathChange)
	for _, ch := range res.Changes {
		got[ch.RelPath+"|"+ch.UpdateType] = ch
	}
	if _, ok := got["剧集/三体/Season 2|Deleted"]; !ok {
		t.Fatalf("缺少被删季目录记录: %+v", res.Changes)
	}
	if _, ok := got["剧集/三体|Modified"]; !ok {
		t.Fatalf("缺少存活父目录 Modified 记录: %+v", res.Changes)
	}
	if _, ok := got["剧集/旧电影|Deleted"]; !ok {
		t.Fatalf("缺少被删电影目录记录: %+v", res.Changes)
	}
	if _, ok := got["剧集|Modified"]; ok {
		t.Fatalf("不应把任务根目录标为 Modified: %+v", res.Changes)
	}
}

func TestScanCleanupWholeMultiSeasonShowDeletion(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	drv := &metadataTestDriver{
		items: map[string][]domain.FileItem{
			"library": {{ID: "show", Name: "三体", IsDir: true}},
			"show": {
				{ID: "s1", Name: "Season 1", IsDir: true},
				{ID: "s2", Name: "Season 2", IsDir: true},
			},
			"s1": {
				{ID: "e1", Name: "S01E01.mkv", Size: 1024},
				{ID: "e2", Name: "S01E02.mkv", Size: 1024},
			},
			"s2": {
				{ID: "e3", Name: "S02E01.mkv", Size: 1024},
				{ID: "e4", Name: "S02E02.mkv", Size: 1024},
			},
		},
	}
	files := file.NewService(driverexec.New(metadataTestProvider{drv: drv}, nil), nil, nil, nil, nil, nil)
	task := &domain.StrmTask{
		ID:           3,
		AccountID:    1,
		ParentID:     "library",
		OutputFolder: "剧集",
		Recursive:    true,
		ScanMode:     domain.StrmScanModeIncrementalUpdate,
	}
	deps := ScanDeps{
		Files:    files,
		StrmDir:  root,
		BaseURL:  "http://litepan.test",
		Token:    "tok-3",
		Settings: ScanSettings{DefaultExtensions: "mkv"},
	}

	if _, err := ScanTask(context.Background(), task, deps, domain.StrmRunModeFull); err != nil {
		t.Fatalf("初始扫描失败: %v", err)
	}

	// 整部多季剧集被删除
	drv.items["library"] = nil
	delete(drv.items, "show")
	delete(drv.items, "s1")
	delete(drv.items, "s2")

	res, err := ScanTask(context.Background(), task, deps, domain.StrmRunModeFull)
	if err != nil {
		t.Fatalf("整剧删除扫描失败: %v", err)
	}
	if len(res.Changes) != 1 {
		t.Fatalf("整部多季剧删除应收敛为 1 条顶层目录 Deleted，实际: %+v", res.Changes)
	}
	ch := res.Changes[0]
	if ch.RelPath != "剧集/三体" || ch.UpdateType != PathChangeDeleted || !ch.IsDir {
		t.Fatalf("整剧删除记录异常: %+v", ch)
	}
}
