package strm

import (
	"path/filepath"
	"strings"
	"time"
)

const (
	PathChangeCreated  = "Created"
	PathChangeModified = "Modified"
	PathChangeDeleted  = "Deleted"
)

type PathChange struct {
	RelPath    string
	TaskRelDir string
	UpdateType string
	IsDir      bool
}

type ScanChangeReport struct {
	Seq        uint64
	TaskID     int64
	TaskRelDir string
	FinishedAt time.Time
	Changes    []PathChange
}

func normalizeChangeRelPath(raw string) string {
	cleaned := strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	cleaned = strings.TrimPrefix(cleaned, "/")
	if cleaned == "" {
		return ""
	}
	cleaned = filepath.ToSlash(filepath.Clean(cleaned))
	if cleaned == "." || cleaned == "/" || strings.HasPrefix(cleaned, "../") || cleaned == ".." {
		return ""
	}
	return cleaned
}

func appendPathChange(dst []PathChange, relPath, taskRelDir, updateType string, isDir bool) []PathChange {
	rel := normalizeChangeRelPath(relPath)
	if rel == "" {
		return dst
	}
	return append(dst, PathChange{
		RelPath:    rel,
		TaskRelDir: normalizeChangeRelPath(taskRelDir),
		UpdateType: updateType,
		IsDir:      isDir,
	})
}

func clonePathChanges(in []PathChange) []PathChange {
	if len(in) == 0 {
		return nil
	}
	out := make([]PathChange, len(in))
	copy(out, in)
	return out
}
