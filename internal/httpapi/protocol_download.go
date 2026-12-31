package httpapi

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"iot-platform/internal/model"
)

func (s *Server) downloadProtocolPackageV2(w http.ResponseWriter, r *http.Request) {
	extendWriteDeadline(w, r, 15*time.Minute)
	release, data, ok := s.readProtocolDownloadV2(w, r)
	if !ok {
		return
	}
	filename := release.ProtocolID + "-" + release.Version + "-package.zip"
	writeProtocolDownloadV2(w, data, filename, "application/zip")
	s.audit(r, "protocol.v2.package.download", "protocolRelease", release.ProtocolID+"@"+release.Version, nil)
}

// 下载操作先在已认证租户内解析对应版本，仅接受安装阶段为该确切版本生成的
// 制品路径；os.Root 进一步防止符号链接逃逸数据根目录。
func (s *Server) readProtocolDownloadV2(w http.ResponseWriter, r *http.Request) (model.ProtocolRelease, []byte, bool) {
	tenant := claims(r).TenantID
	id, version := r.PathValue("id"), r.PathValue("version")
	var empty model.ProtocolRelease
	if !protocolSegmentV2.MatchString(tenant) || !protocolSegmentV2.MatchString(id) || !protocolSegmentV2.MatchString(version) {
		problem(w, 422, "协议标识或版本号无效")
		return empty, nil, false
	}
	release, err := s.engine.Repo.GetProtocolRelease(r.Context(), tenant, id, version)
	if err != nil {
		problem(w, 404, "协议版本不存在")
		return empty, nil, false
	}
	storedPath, _ := release.Artifact["packagePath"].(string)
	if storedPath == "" {
		problem(w, 404, "该协议版本没有可下载的协议制品")
		return empty, nil, false
	}
	expectedPath := filepath.Join("protocol-releases", tenant, id, version, "package.zip")
	if filepath.ToSlash(storedPath) != filepath.ToSlash(expectedPath) {
		problem(w, 409, "协议制品路径与当前租户及版本不匹配")
		return empty, nil, false
	}
	if s.cfg.Distributed() {
		hash, _ := release.Artifact["packageSha256"].(string)
		obj, err := s.engine.Archive.GetObject(r.Context(), "protocol", hash)
		if err != nil {
			s.fail(w, r, err, "协议包读取失败")
			return empty, nil, false
		}
		defer obj.Close()
		data, err := io.ReadAll(io.LimitReader(obj, maxProtocolPackageV2+1))
		if err != nil || int64(len(data)) > maxProtocolPackageV2 || !protocolDownloadHashMatchesV2(data, hash) {
			problem(w, 409, "协议包校验失败")
			return empty, nil, false
		}
		return release, data, true
	}
	root, err := os.OpenRoot(s.cfg.DataDir)
	if err != nil {
		s.fail(w, r, err, "无法读取协议制品目录")
		return empty, nil, false
	}
	defer root.Close()
	file, err := root.Open(expectedPath)
	if err != nil {
		problem(w, 404, "协议制品文件不存在或无法读取")
		return empty, nil, false
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > maxProtocolPackageV2 {
		problem(w, 409, "协议制品文件无效或超过大小限制")
		return empty, nil, false
	}
	data, err := io.ReadAll(io.LimitReader(file, maxProtocolPackageV2+1))
	if err != nil || int64(len(data)) > maxProtocolPackageV2 {
		s.fail(w, r, err, "读取协议制品失败")
		return empty, nil, false
	}
	expectedHash, _ := release.Artifact["packageSha256"].(string)
	if !protocolDownloadHashMatchesV2(data, expectedHash) {
		problem(w, 409, "协议制品 SHA-256 校验失败")
		return empty, nil, false
	}
	return release, data, true
}

func protocolDownloadHashMatchesV2(data []byte, expected string) bool {
	digest := sha256.Sum256(data)
	return strings.EqualFold(hex.EncodeToString(digest[:]), expected)
}

func writeProtocolDownloadV2(w http.ResponseWriter, data []byte, filename, contentType string) {
	digest := sha256.Sum256(data)
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, filename))
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.Header().Set("X-Content-SHA256", hex.EncodeToString(digest[:]))
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}
