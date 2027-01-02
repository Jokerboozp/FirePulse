package httpapi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gorilla/websocket"

	"iot-platform/internal/cameras"
	"iot-platform/internal/model"
)

func (s *Server) startCameraPlaySession(w http.ResponseWriter, r *http.Request) {
	if !s.requireCameras(w) {
		return
	}
	c := claims(r)
	camID := r.PathValue("id")
	var in struct {
		Profile string `json:"profile"`
		AlarmID string `json:"alarmId"`
	}
	if !decodeCameraBody(w, r, &in, 8<<10, true) {
		return
	}
	cam, err := s.cameras.GetCamera(r.Context(), c.TenantID, camID)
	if err != nil {
		s.cameraProblem(w, r, err, "读取摄像头失败")
		return
	}
	allowed := s.cameraAccessible(r.Context(), c.TenantID, cam)
	if !allowed && strings.TrimSpace(in.AlarmID) != "" {
		if alarm, err := s.engine.Repo.GetAlarm(r.Context(), c.TenantID, strings.TrimSpace(in.AlarmID)); err == nil {
			allowed = s.cameraMatchesAlarm(r.Context(), c.TenantID, cam.ID, alarm)
		}
	}
	if !allowed {
		problem(w, 404, "摄像头不存在")
		return
	}
	session, err := s.cameras.StartPlaySession(r.Context(), c.TenantID, c.Username, cam.ID, in.Profile)
	if err != nil {
		s.cameraProblem(w, r, err, "发起实时视频播放失败")
		return
	}
	write(w, 200, session)
}

func (s *Server) controlCameraPTZ(w http.ResponseWriter, r *http.Request) {
	cam, ok := s.loadAccessibleCamera(w, r)
	if !ok {
		return
	}
	var in struct {
		Command string `json:"command"`
		Speed   int    `json:"speed"`
	}
	if decode(w, r, &in) != nil {
		return
	}
	if err := s.cameras.ControlPTZ(r.Context(), claims(r).TenantID, cam.ID, in.Command, in.Speed); err != nil {
		s.cameraProblem(w, r, err, "云台控制失败")
		return
	}
	write(w, 200, map[string]any{"status": "sent", "command": in.Command})
}

func parseTimeParam(raw string, fallback time.Time) (time.Time, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return fallback, nil
	}
	for _, layout := range []string{time.RFC3339, "2006-01-02T15:04:05", "2006-01-02 15:04:05"} {
		if t, err := time.ParseInLocation(layout, raw, model.ReportZone); err == nil {
			return t, nil
		}
	}
	return time.Time{}, errors.New("时间格式无效，请使用 RFC3339 或 YYYY-MM-DD HH:MM:SS")
}

func (s *Server) listCameraRecordings(w http.ResponseWriter, r *http.Request) {
	cam, ok := s.loadAccessibleCamera(w, r)
	if !ok {
		return
	}
	now := time.Now().In(model.ReportZone)
	start, err := parseTimeParam(r.URL.Query().Get("start"), now.Add(-24*time.Hour))
	if err != nil {
		problem(w, 422, err.Error())
		return
	}
	end, err := parseTimeParam(r.URL.Query().Get("end"), now)
	if err != nil {
		problem(w, 422, err.Error())
		return
	}
	items, err := s.cameras.QueryRecordings(r.Context(), claims(r).TenantID, cam.ID, start, end)
	if err != nil {
		s.cameraProblem(w, r, err, "查询历史录像列表失败")
		return
	}
	write(w, 200, map[string]any{"items": items})
}

func (s *Server) startCameraPlaybackSession(w http.ResponseWriter, r *http.Request) {
	cam, ok := s.loadAccessibleCamera(w, r)
	if !ok {
		return
	}
	var in struct {
		Start    string `json:"start"`
		End      string `json:"end"`
		FilePath string `json:"filePath"`
	}
	if decode(w, r, &in) != nil {
		return
	}
	c := claims(r)
	if strings.TrimSpace(in.FilePath) != "" {
		session, err := s.cameras.StartLocalRecordingSession(r.Context(), c.TenantID, c.Username, cam.ID, in.FilePath)
		if err != nil {
			s.cameraProblem(w, r, err, "发起本地录像回放失败")
			return
		}
		write(w, 200, session)
		return
	}
	now := time.Now().In(model.ReportZone)
	start, err := parseTimeParam(in.Start, now.Add(-1*time.Hour))
	if err != nil {
		problem(w, 422, err.Error())
		return
	}
	end, err := parseTimeParam(in.End, now)
	if err != nil {
		problem(w, 422, err.Error())
		return
	}
	session, err := s.cameras.StartPlaybackSession(r.Context(), c.TenantID, c.Username, cam.ID, start, end)
	if err != nil {
		s.cameraProblem(w, r, err, "发起录像回放失败")
		return
	}
	write(w, 200, session)
}

func (s *Server) loadAlarmCamera(w http.ResponseWriter, r *http.Request, tenantID, cameraID string, alarm model.Alarm) (cameras.Camera, bool) {
	cam, err := s.cameras.GetCamera(r.Context(), tenantID, cameraID)
	if err != nil {
		s.cameraProblem(w, r, err, "读取摄像头失败")
		return cameras.Camera{}, false
	}
	if !s.cameraAccessible(r.Context(), tenantID, cam) && !s.cameraMatchesAlarm(r.Context(), tenantID, cam.ID, alarm) {
		problem(w, 404, "摄像头不存在")
		return cameras.Camera{}, false
	}
	return cam, true
}

func (s *Server) recordAlarmCameraClip(w http.ResponseWriter, r *http.Request) {
	if !s.requireCameras(w) {
		return
	}
	c := claims(r)
	alarmID, cameraID := r.PathValue("id"), r.PathValue("cameraId")
	alarm, ok := s.loadAttachableAlarm(w, r, c.TenantID, alarmID, "对象存储未配置，无法保存录像附件")
	if !ok {
		return
	}
	cam, ok := s.loadAlarmCamera(w, r, c.TenantID, cameraID, alarm)
	if !ok {
		return
	}
	var in struct {
		Seconds int `json:"seconds"`
	}
	if !decodeCameraBody(w, r, &in, 4<<10, true) {
		return
	}
	if in.Seconds <= 0 {
		in.Seconds = 30
	}
	if in.Seconds > 60 {
		in.Seconds = 60
	}
	tenantID, username := c.TenantID, c.Username
	onComplete := func(camMeta cameras.Camera, data []byte, clipErr error) {
		if clipErr != nil {
			if s.log != nil {
				s.log.Warn("alarm clip record finalize failed", "alarmId", alarmID, "cameraId", cameraID, "error", clipErr)
			}
			return
		}
		contentType, ext, valid := attachmentType(data)
		if !valid {
			if s.log != nil {
				s.log.Warn("alarm clip record produced invalid mp4", "alarmId", alarmID, "cameraId", cameraID, "size", len(data))
			}
			return
		}
		saveCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		fileLabel := fmt.Sprintf("录像_%s_%s", camMeta.Name, time.Now().Format("20060102_150405"))
		_, att, storageErr, err := s.saveAlarmAttachmentBytes(saveCtx, tenantID, alarmID, username, fileLabel, data, contentType, ext)
		if err != nil {
			if s.log != nil {
				if storageErr {
					s.log.Error("store camera clip attachment failed", "alarmId", alarmID, "cameraId", cameraID, "error", err)
				} else {
					s.log.Warn("add camera clip attachment failed", "alarmId", alarmID, "cameraId", cameraID, "error", err)
				}
			}
			return
		}
		if s.log != nil {
			s.log.Info("saved alarm clip attachment", "alarmId", alarmID, "cameraId", cameraID, "attachmentId", att.ID, "size", att.Size)
		}
	}
	if err := s.cameras.StartAlarmClipRecord(r.Context(), tenantID, cam.ID, in.Seconds, model.MaxAlarmAttachmentSize, onComplete); err != nil {
		s.cameraProblem(w, r, err, "启动报警短录像失败")
		return
	}
	write(w, 200, map[string]any{"status": "recording", "seconds": in.Seconds})
}

// --- 媒体代理（WebRTC SDP 与 WS/HTTP-FLV） ---

func (s *Server) cameraStreamWebRTC(w http.ResponseWriter, r *http.Request) {
	tk, ok := s.authenticatePlayToken(w, r)
	if !ok {
		return
	}
	if tk.RecordFile != "" {
		problem(w, 401, "录像令牌不可用于实时流")
		return
	}
	offerSDP, err := io.ReadAll(io.LimitReader(r.Body, 256<<10))
	if err != nil || len(bytes.TrimSpace(offerSDP)) == 0 {
		problem(w, 400, "缺少 WebRTC SDP Offer")
		return
	}
	body, statusCode, err := s.cameras.ZLM().WebRTCPlay(r.Context(), tk.App, tk.Stream, offerSDP)
	if err != nil {
		s.cameraProblem(w, r, err, "WebRTC 信令交互失败")
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(statusCode)
	_, _ = w.Write(body)
}

var flvProxyClient = &http.Client{
	Timeout: 0, // 实时流响应体长连接无总超时；建连与响应头等待时间在下方受限
	Transport: &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ResponseHeaderTimeout: 10 * time.Second,
		MaxIdleConnsPerHost:   32,
	},
}

func (s *Server) wsOriginAllowed(r *http.Request) bool {
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		return true
	}
	for _, allowed := range s.cfg.CORSAllowedOrigins {
		if strings.EqualFold(strings.TrimSpace(allowed), origin) {
			return true
		}
	}
	u, err := url.Parse(origin)
	if err != nil {
		return false
	}
	if strings.EqualFold(u.Host, r.Host) {
		return true
	}
	if s.cfg.DevMode {
		host := strings.ToLower(u.Hostname())
		return host == "localhost" || host == "127.0.0.1" || host == "::1"
	}
	return false
}

func (s *Server) cameraStreamFLV(w http.ResponseWriter, r *http.Request) {
	tk, ok := s.authenticatePlayToken(w, r)
	if !ok {
		return
	}
	if tk.RecordFile != "" {
		problem(w, 401, "录像令牌不可用于实时流")
		return
	}
	// 实时视频为长连接，取消服务端写入截止时间。
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})

	if websocket.IsWebSocketUpgrade(r) {
		upgrader := websocket.Upgrader{
			ReadBufferSize:  4096,
			WriteBufferSize: 32768,
			CheckOrigin:     s.wsOriginAllowed,
		}
		clientConn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer clientConn.Close()
		clientConn.SetReadLimit(4096)

		upstreamURL := s.cameras.ZLM().InternalWSFLVURL(tk.App, tk.Stream)
		dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
		upConn, _, err := dialer.DialContext(r.Context(), upstreamURL, nil)
		if err != nil {
			_ = clientConn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseTryAgainLater, "upstream stream unavailable"), time.Now().Add(2*time.Second))
			return
		}
		defer upConn.Close()
		stop := context.AfterFunc(r.Context(), func() {
			_ = upConn.Close()
			_ = clientConn.Close()
		})
		defer stop()

		const wsWriteTimeout = 10 * time.Second
		errCh := make(chan error, 2)
		go func() {
			for {
				mt, msg, err := upConn.ReadMessage()
				if err != nil {
					errCh <- err
					return
				}
				_ = clientConn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
				if err := clientConn.WriteMessage(mt, msg); err != nil {
					errCh <- err
					return
				}
			}
		}()
		go func() {
			for {
				if _, _, err := clientConn.ReadMessage(); err != nil {
					errCh <- err
					return
				}
			}
		}()
		<-errCh
		return
	}

	// 普通 HTTP-FLV 降级代理
	upstreamURL := s.cameras.ZLM().InternalFLVURL(tk.App, tk.Stream)
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, upstreamURL, nil)
	if err != nil {
		s.fail(w, r, err, "创建流代理请求失败")
		return
	}
	resp, err := flvProxyClient.Do(req)
	if err != nil {
		problem(w, 502, "拉取 FLV 实时流失败")
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		problem(w, resp.StatusCode, "实时流尚未就绪")
		return
	}
	w.Header().Set("Content-Type", "video/x-flv")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	buf := make([]byte, 32*1024)
	flusher, _ := w.(http.Flusher)
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			if _, writeErr := w.Write(buf[:n]); writeErr != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if readErr != nil {
			return
		}
	}
}

func (s *Server) cameraStreamMP4(w http.ResponseWriter, r *http.Request) {
	tk, ok := s.authenticatePlayToken(w, r)
	if !ok {
		return
	}
	if len(tk.RecordFile) < 10 {
		problem(w, 401, "无效的录像播放令牌")
		return
	}
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})

	period := tk.RecordFile[:10]
	resp, err := s.cameras.ZLM().OpenMP4RecordStream(
		r.Context(),
		flvProxyClient,
		tk.App,
		tk.Stream,
		period,
		tk.RecordFile,
		r.Header.Get("Range"),
		r.Header.Get("If-Range"),
	)
	if err != nil {
		problem(w, 502, "读取历史录像流失败")
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		problem(w, 404, "历史录像片段不存在或已过期清理")
		return
	}
	if resp.StatusCode >= 400 && resp.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		problem(w, resp.StatusCode, "录像服务响应异常")
		return
	}
	for _, hdr := range []string{"Content-Range", "Accept-Ranges", "Content-Length", "ETag", "Last-Modified"} {
		if val := resp.Header.Get(hdr); val != "" {
			w.Header().Set(hdr, val)
		}
	}
	if w.Header().Get("Accept-Ranges") == "" {
		w.Header().Set("Accept-Ranges", "bytes")
	}
	w.Header().Set("Content-Type", "video/mp4")
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

// --- 抓拍并直接保存为告警附件 ---

func (s *Server) captureAlarmCameraSnapshot(w http.ResponseWriter, r *http.Request) {
	if !s.requireCameras(w) {
		return
	}
	c := claims(r)
	alarmID := r.PathValue("id")
	cameraID := r.PathValue("cameraId")

	alarm, ok := s.loadAttachableAlarm(w, r, c.TenantID, alarmID, "对象存储未配置，无法保存抓拍附件")
	if !ok {
		return
	}

	cam, ok := s.loadAlarmCamera(w, r, c.TenantID, cameraID, alarm)
	if !ok {
		return
	}

	data, camMeta, err := s.cameras.CaptureSnapshot(r.Context(), c.TenantID, cam.ID)
	if err != nil {
		s.cameraProblem(w, r, err, "摄像头抓拍失败")
		return
	}
	contentType, ext, ok := attachmentType(data)
	if !ok {
		problem(w, 502, "抓拍返回的数据不是有效图片")
		return
	}
	fileLabel := fmt.Sprintf("抓拍_%s_%s", camMeta.Name, time.Now().Format("20060102_150405"))
	s.persistAlarmAttachment(w, r, c, alarmID, fileLabel, data, contentType, ext, "store camera snapshot attachment failed", "抓拍附件保存失败，请检查对象存储", "cameraId", cameraID)
}

// --- ZLMediaKit Webhook 回调 ---

func (s *Server) zlmHook(w http.ResponseWriter, r *http.Request) {
	if s.cameras == nil {
		write(w, 200, map[string]any{"code": 0, "msg": "ok"})
		return
	}
	if !s.cameras.VerifyWebhookSecret(r.URL.Query().Get("secret")) {
		problem(w, 401, "invalid webhook secret")
		return
	}
	var payload struct {
		App      string `json:"app"`
		Stream   string `json:"stream"`
		StreamID string `json:"stream_id"`
	}
	if !decodeCameraBody(w, r, &payload, 64<<10, false) {
		return
	}

	switch r.PathValue("event") {
	case "on_stream_none_reader":
		shouldClose := s.cameras.HandleZLMStreamNoneReader(r.Context(), payload.App, payload.Stream)
		write(w, 200, map[string]any{"code": 0, "close": shouldClose})
	case "on_rtp_server_timeout":
		streamID := payload.StreamID
		if streamID == "" {
			streamID = payload.Stream
		}
		s.cameras.HandleZLMRTPTimeout(r.Context(), streamID)
		write(w, 200, map[string]any{"code": 0, "msg": "ok"})
	default:
		write(w, 200, map[string]any{"code": 0, "msg": "ok"})
	}
}
