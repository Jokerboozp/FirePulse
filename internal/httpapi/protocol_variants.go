package httpapi

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"iot-platform/internal/model"
)

// Store only new files belonging to this attempted immutable release. Native
// validation has already run; foreign binaries are explicitly untested here.
func storeProtocolVariants(root, directory string, artifact map[string]any, entries map[string][]byte, manifest protocolPackageManifestV2) (created []string, err error) {
	defer func() {
		if err != nil {
			for _, path := range created {
				_ = os.Remove(path)
			}
		}
	}()
	if len(manifest.Entrypoints) > 6 {
		return nil, errors.New("at most six protocol platforms are supported")
	}
	native := runtime.GOOS + "-" + runtime.GOARCH
	variants := map[string]any{}
	var total int
	for target, entry := range manifest.Entrypoints {
		platform := model.ProtocolPlatform(target)
		if platform == "" || platform != target {
			return created, errors.New("unsupported protocol artifact platform")
		}
		cleanEntry := filepath.ToSlash(filepath.Clean(strings.TrimSpace(entry)))
		data := entries[cleanEntry]
		total += len(data)
		if len(data) == 0 || len(data) > 64<<20 || total > 128<<20 {
			return created, errors.New("protocol artifact exceeds per-platform or total size limits")
		}
		if platform == native {
			continue
		}
		name := "artifact-" + platform
		if len(platform) > 8 && platform[:8] == "windows-" {
			name += ".exe"
		}
		path := filepath.Join(directory, name)
		if err = writeExclusiveFile(path, data, 0700); err != nil {
			return created, err
		}
		created = append(created, path)
		relative, _ := filepath.Rel(root, path)
		digest := sha256.Sum256(data)
		variants[platform] = map[string]any{"platform": platform, "path": filepath.ToSlash(relative), "sha256": hex.EncodeToString(digest[:]), "size": len(data), "validation": "UNTESTED", "testCases": 0}
	}
	artifact["variants"], artifact["validation"] = variants, "PASSED"
	return created, nil
}
