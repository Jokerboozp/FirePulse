package cameras

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"iot-platform/internal/model"
)

// --- 按需播放、连通性测试、抓拍与 ZLMediaKit 回调 ---

func streamKey(cam Camera, profile string) (app, stream string) {
	if cam.AccessType == AccessTypeGB28181 {
		return appGB28181, fmt.Sprintf("gb_%s_%s", cam.GBDeviceID, cam.GBChannelID)
	}
	if profile == "sub" && cam.SubStreamURLEnc != "" {
		return appProxy, cam.ID + "_sub"
	}
	return appProxy, cam.ID + "_main"
}

func (s *Service) resolveOnlineGBDevice(ctx context.Context, tenantID, gbDeviceID string) (GBDevice, error) {
	if s.gb == nil {
		return GBDevice{}, ErrGBUnavailable
	}
	dev, err := s.store.FindGBDeviceByCode(ctx, gbDeviceID)
	if err != nil {
		return GBDevice{}, err
	}
	if dev.TenantID != tenantID {
		return GBDevice{}, ErrNotFound
	}
	if dev.Status != StatusOnline || dev.RemoteIP == "" || dev.RemotePort <= 0 {
		return GBDevice{}, ErrDeviceOffline
	}
	return dev, nil
}

func (s *Service) openGBRTPStream(ctx context.Context, cam Camera, stream string, playback bool, startUnix, endUnix int64) error {
	dev, err := s.resolveOnlineGBDevice(ctx, cam.TenantID, cam.GBDeviceID)
	if err != nil {
		return err
	}
	rtpIP := cmp.Or(s.cfg.ZLMRTCPublicIP, s.cfg.SIPHost)
	if rtpIP == "" {
		return Invalid("未配置 IOT_ZLM_RTP_HOST 或 IOT_GB28181_SIP_HOST，无法下发国标收流地址")
	}
	tcpPassive := dev.Transport != TransportUDP
	tcpMode := 0
	if tcpPassive {
		tcpMode = 1
	}
	var ssrcStr string
	var ssrcNum uint32
	if playback {
		ssrcStr, ssrcNum = s.gb.NextPlaybackSSRC()
	} else {
		ssrcStr, ssrcNum = s.gb.NextSSRC()
	}
	rtpPort, err := s.zlm.OpenRtpServer(ctx, stream, tcpMode, ssrcNum)
	if err != nil {
		return err
	}
	if playback {
		_, err = s.gb.StartPlayback(ctx, stream, dev.GBDeviceID, cam.GBChannelID, dev.RemoteIP, dev.RemotePort, rtpIP, rtpPort, tcpPassive, ssrcStr, startUnix, endUnix)
	} else {
		_, err = s.gb.StartPlay(ctx, stream, dev.GBDeviceID, cam.GBChannelID, dev.RemoteIP, dev.RemotePort, rtpIP, rtpPort, tcpPassive, ssrcStr)
	}
	if err != nil {
		_ = s.zlm.CloseRtpServer(context.Background(), stream)
		return err
	}
	s.mu.Lock()
	s.gbStreams[stream] = true
	s.mu.Unlock()
	return nil
}

func (s *Service) startProxyStream(ctx context.Context, cam Camera, profile, app, stream string) error {
	enc := cam.StreamURLEnc
	if profile == "sub" && cam.SubStreamURLEnc != "" {
		enc = cam.SubStreamURLEnc
	}
	plainURL, err := s.cipher.Open(cam.TenantID, cam.ID, enc)
	if err != nil {
		return err
	}
	if err := s.ValidatePullURL(cam.AccessType, plainURL); err != nil {
		return err
	}
	key, err := s.zlm.AddStreamProxy(ctx, app, stream, plainURL)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.proxyKeys[app+"/"+stream] = key
	s.mu.Unlock()
	return nil
}

func (s *Service) ensureStreamActive(ctx context.Context, cam Camera, profile string) (string, string, error) {
	if !s.MediaConfigured() {
		return "", "", ErrMediaUnavailable
	}
	s.syncZLMWebRTCHost(ctx)
	app, stream := streamKey(cam, profile)
	_, err, _ := s.startGroup.Do(app+"/"+stream, func() (any, error) {
		if alive, err := s.zlm.StreamAlive(ctx, app, stream); err == nil && alive {
			return nil, nil
		}
		if cam.AccessType == AccessTypeGB28181 {
			return nil, s.openGBRTPStream(ctx, cam, stream, false, 0, 0)
		}
		return nil, s.startProxyStream(ctx, cam, profile, app, stream)
	})
	if err != nil {
		return "", "", err
	}
	return app, stream, nil
}

func (s *Service) getEnabledCamera(ctx context.Context, tenantID, cameraID string) (Camera, error) {
	cam, err := s.store.GetCamera(ctx, tenantID, cameraID)
	if err != nil {
		return Camera{}, err
	}
	if !cam.Enabled {
		return Camera{}, Invalid("该摄像头已停用")
	}
	return cam, nil
}

func (s *Service) issuePlaySession(tenantID, userID string, cam Camera, profile, app, stream string, includeSub bool) (PlaySession, error) {
	token, exp, err := s.tokens.Issue(tenantID, userID, cam.ID, app, stream, time.Now())
	if err != nil {
		return PlaySession{}, err
	}
	return PlaySession{
		CameraID:     cam.ID,
		CameraName:   cam.Name,
		Profile:      profile,
		App:          app,
		Stream:       stream,
		Token:        token,
		ExpiresAt:    exp,
		WebRTCURL:    "/api/v1/cameras/stream/webrtc?token=" + url.QueryEscape(token),
		FLVURL:       "/api/v1/cameras/stream/flv?token=" + url.QueryEscape(token),
		Preferred:    "webrtc",
		HasSubStream: includeSub && cam.SubStreamURLEnc != "",
	}, nil
}

// StartPlaySession 按需拉起媒体流并签发 60 秒有效的播放令牌。
func (s *Service) StartPlaySession(ctx context.Context, tenantID, userID, cameraID, profile string) (PlaySession, error) {
	cam, err := s.getEnabledCamera(ctx, tenantID, cameraID)
	if err != nil {
		return PlaySession{}, err
	}
	if profile != "sub" || cam.SubStreamURLEnc == "" {
		profile = "main"
	}
	app, stream, err := s.ensureStreamActive(ctx, cam, profile)
	if err != nil {
		return PlaySession{}, err
	}
	return s.issuePlaySession(tenantID, userID, cam, profile, app, stream, true)
}

func (s *Service) waitStreamAlive(ctx context.Context, app, stream string, attempts int, interval time.Duration) (bool, error) {
	for i := range attempts {
		if ok, _ := s.zlm.StreamAlive(ctx, app, stream); ok {
			return true, nil
		}
		if i+1 == attempts {
			break
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false, ctx.Err()
		case <-timer.C:
		}
	}
	return false, nil
}

// TestCamera 检测摄像头连通性并更新其在线状态。
func (s *Service) TestCamera(ctx context.Context, tenantID, cameraID string) (Camera, error) {
	cam, err := s.store.GetCamera(ctx, tenantID, cameraID)
	if err != nil {
		return Camera{}, err
	}
	now := time.Now().UnixMilli()
	if !s.MediaConfigured() {
		return Camera{}, ErrMediaUnavailable
	}
	app, stream, err := s.ensureStreamActive(ctx, cam, "main")
	if err != nil {
		_ = s.store.UpdateCameraStatus(ctx, tenantID, cam.ID, StatusOffline, now, err.Error())
		return Camera{}, err
	}
	alive, err := s.waitStreamAlive(ctx, app, stream, 8, 500*time.Millisecond)
	if err != nil {
		return Camera{}, err
	}
	if alive {
		_ = s.store.UpdateCameraStatus(ctx, tenantID, cam.ID, StatusOnline, now, "")
	} else {
		_ = s.store.UpdateCameraStatus(ctx, tenantID, cam.ID, StatusOffline, now, "未能在 4 秒内拉取到有效媒体流")
	}
	return s.GetCamera(ctx, tenantID, cam.ID)
}

// CaptureSnapshot 通过 ZLMediaKit getSnap 接口抓拍单帧 JPEG 图像。
func (s *Service) CaptureSnapshot(ctx context.Context, tenantID, cameraID string) ([]byte, Camera, error) {
	cam, err := s.getEnabledCamera(ctx, tenantID, cameraID)
	if err != nil {
		return nil, Camera{}, err
	}
	app, stream, err := s.ensureStreamActive(ctx, cam, "main")
	if err != nil {
		return nil, Camera{}, err
	}
	if _, err := s.waitStreamAlive(ctx, app, stream, 6, 400*time.Millisecond); err != nil {
		return nil, Camera{}, err
	}
	snap, err := s.zlm.GetSnap(ctx, s.zlm.InternalStreamRTSPURL(app, stream), 10)
	if err != nil {
		return nil, Camera{}, err
	}
	return snap, s.decorateCamera(cam), nil
}

// HandleZLMStreamNoneReader 在无观看者时关闭空闲的 GB/T 28181 会话或拉流代理。
// 若该流仍有活跃的告警录像任务，则返回 false 保持拉流不断开。
func (s *Service) HandleZLMStreamNoneReader(ctx context.Context, app, stream string) bool {
	proxyMapKey := app + "/" + stream
	s.mu.Lock()
	if s.activeClips[proxyMapKey] != nil {
		s.mu.Unlock()
		return false
	}
	isGB := s.gbStreams[stream]
	delete(s.gbStreams, stream)
	proxyKey := s.proxyKeys[proxyMapKey]
	delete(s.proxyKeys, proxyMapKey)
	s.mu.Unlock()

	if isGB || app == appGB28181 {
		if s.gb != nil {
			_ = s.gb.StopPlay(ctx, stream)
		}
		if s.MediaConfigured() {
			_ = s.zlm.CloseRtpServer(ctx, stream)
		}
		return true
	}
	if proxyKey != "" && s.MediaConfigured() {
		_ = s.zlm.DelStreamProxy(ctx, proxyKey)
	}
	return true
}

// HandleZLMRTPTimeout 在 RTP 收流超时时清理对应的 GB/T 28181 SIP 会话。
func (s *Service) HandleZLMRTPTimeout(ctx context.Context, streamID string) {
	s.mu.Lock()
	delete(s.gbStreams, streamID)
	s.mu.Unlock()
	if s.gb != nil {
		_ = s.gb.StopPlay(ctx, streamID)
	}
}

// ControlPTZ 下发 GB/T 28181 PTZ 云台控制指令（up/down/left/right/zoom_in/zoom_out/stop）。
func (s *Service) ControlPTZ(ctx context.Context, tenantID, cameraID, cmd string, speed int) error {
	cam, err := s.getEnabledCamera(ctx, tenantID, cameraID)
	if err != nil {
		return err
	}
	if cam.AccessType != AccessTypeGB28181 {
		return Invalid("仅 GB/T 28181 国标摄像头支持云台控制")
	}
	dev, err := s.resolveOnlineGBDevice(ctx, tenantID, cam.GBDeviceID)
	if err != nil {
		return err
	}
	return s.gb.SendPTZ(ctx, dev.GBDeviceID, cam.GBChannelID, dev.RemoteIP, dev.RemotePort, cmd, speed)
}

// QueryRecordings 查询 GB/T 28181 NVR 通道录像或本地 ZLMediaKit MP4 录像片段。
func (s *Service) QueryRecordings(ctx context.Context, tenantID, cameraID string, start, end time.Time) ([]RecordingItem, error) {
	cam, err := s.getEnabledCamera(ctx, tenantID, cameraID)
	if err != nil {
		return nil, err
	}
	if !end.After(start) {
		return nil, Invalid("结束时间须晚于开始时间")
	}
	if cam.AccessType == AccessTypeGB28181 {
		dev, err := s.resolveOnlineGBDevice(ctx, tenantID, cam.GBDeviceID)
		if err != nil {
			return nil, err
		}
		items, err := s.gb.QueryRecordInfo(ctx, dev.GBDeviceID, cam.GBChannelID, dev.RemoteIP, dev.RemotePort, start.Format("2006-01-02T15:04:05"), end.Format("2006-01-02T15:04:05"))
		if err != nil {
			return nil, err
		}
		out := make([]RecordingItem, 0, len(items))
		for i, it := range items {
			out = append(out, RecordingItem{
				ID:        fmt.Sprintf("gb-%d", i+1),
				Name:      cmp.Or(it.Name, fmt.Sprintf("%s ~ %s", it.StartTime, it.EndTime)),
				Source:    "gb28181",
				StartTime: it.StartTime,
				EndTime:   it.EndTime,
				FilePath:  it.FilePath,
			})
		}
		return out, nil
	}
	if !s.MediaConfigured() {
		return []RecordingItem{}, nil
	}
	app, stream := streamKey(cam, "main")
	// ZLMediaKit 按录制端本地日历日期分目录存放 MP4。先列举已有日期目录，
	// 避免稀疏或跨度很大的时间范围按天盲目展开查询。
	days, err := s.zlm.GetMP4RecordFiles(ctx, app, stream, "")
	if err != nil {
		return nil, err
	}
	first, last := start.In(model.ReportZone).Format(time.DateOnly), end.In(model.ReportZone).Format(time.DateOnly)
	out := []RecordingItem{}
	for _, dir := range days {
		day := strings.TrimSuffix(dir, "/")
		if len(day) != len(time.DateOnly) || day < first || day > last {
			continue
		}
		paths, err := s.zlm.GetMP4RecordFiles(ctx, app, stream, day)
		if err != nil {
			return nil, err
		}
		for _, name := range paths {
			// ZLMediaKit 将已完成的录像片段命名为 YYYY-MM-DD-HH-MM-SS-<序号>.mp4。
			const layout = "2006-01-02-15-04-05"
			if len(name) < len(layout) || !strings.HasPrefix(name, day+"-") || !strings.HasSuffix(name, ".mp4") {
				continue
			}
			at, err := time.ParseInLocation(layout, name[:len(layout)], model.ReportZone)
			if err != nil || at.Before(start) || at.After(end) {
				continue
			}
			out = append(out, RecordingItem{
				ID: "mp4-" + name, Name: name, Source: "zlm_mp4",
				StartTime: at.Format("2006-01-02T15:04:05"), FilePath: name,
			})
		}
	}
	slices.SortFunc(out, func(a, b RecordingItem) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

func validZLMRecordFileName(name string) bool {
	const layout = "2006-01-02-15-04-05"
	if len(name) <= len(layout)+5 || !strings.HasSuffix(name, ".mp4") {
		return false
	}
	if strings.ContainsAny(name, "/\\..") && strings.Contains(name, "..") || strings.ContainsAny(name, "/\\") {
		return false
	}
	if _, err := time.ParseInLocation(layout, name[:len(layout)], model.ReportZone); err != nil {
		return false
	}
	if name[len(layout)] != '-' {
		return false
	}
	seq := strings.TrimSuffix(name[len(layout)+1:], ".mp4")
	if seq == "" {
		return false
	}
	for _, r := range seq {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// StartLocalRecordingSession 为 ZLMediaKit 本地录制的 MP4 片段签发受保护的流式回放会话（支持非国标 RTSP/RTMP/HLS/FLV 与国标本地录像）。
func (s *Service) StartLocalRecordingSession(ctx context.Context, tenantID, userID, cameraID, filePath string) (PlaySession, error) {
	cam, err := s.getEnabledCamera(ctx, tenantID, cameraID)
	if err != nil {
		return PlaySession{}, err
	}
	if !s.MediaConfigured() {
		return PlaySession{}, ErrMediaUnavailable
	}
	cleanName := strings.TrimSpace(filePath)
	if !validZLMRecordFileName(cleanName) {
		return PlaySession{}, Invalid("无效的本地录像文件标识")
	}
	app, stream := streamKey(cam, "main")
	token, exp, err := s.tokens.IssueRecord(tenantID, userID, cam.ID, app, stream, cleanName, time.Now())
	if err != nil {
		return PlaySession{}, err
	}
	return PlaySession{
		CameraID:   cam.ID,
		CameraName: cam.Name,
		Profile:    "playback",
		App:        app,
		Stream:     stream,
		Token:      token,
		ExpiresAt:  exp,
		MP4URL:     "/api/v1/cameras/stream/mp4?token=" + url.QueryEscape(token),
		Preferred:  "mp4",
	}, nil
}

// StartPlaybackSession 通过 ZLMediaKit 按需拉起 GB/T 28181 NVR 历史录像回放流并签发播放令牌。
func (s *Service) StartPlaybackSession(ctx context.Context, tenantID, userID, cameraID string, start, end time.Time) (PlaySession, error) {
	cam, err := s.getEnabledCamera(ctx, tenantID, cameraID)
	if err != nil {
		return PlaySession{}, err
	}
	if cam.AccessType != AccessTypeGB28181 {
		return PlaySession{}, Invalid("仅 GB/T 28181 国标摄像头支持历史录像流回放")
	}
	if !s.MediaConfigured() {
		return PlaySession{}, ErrMediaUnavailable
	}
	if !end.After(start) {
		return PlaySession{}, Invalid("回放结束时间须晚于开始时间")
	}
	s.syncZLMWebRTCHost(ctx)
	stream := fmt.Sprintf("gb_pb_%s_%d", cam.GBChannelID, time.Now().UnixMilli())
	if err := s.openGBRTPStream(ctx, cam, stream, true, start.Unix(), end.Unix()); err != nil {
		return PlaySession{}, err
	}
	return s.issuePlaySession(tenantID, userID, cam, "playback", appGB28181, stream, false)
}

func (s *Service) ensureZLMRecordPath(ctx context.Context) {
	if s.mp4PathSynced.Load() || !s.MediaConfigured() {
		return
	}
	if err := s.zlm.SetServerConfig(ctx, map[string]string{
		"protocol.mp4_save_path": "./www",
		"record.fastStart":       "1",
	}); err != nil {
		s.log.Warn("sync zlm mp4_save_path failed", "error", err)
		return
	}
	s.mp4PathSynced.Store(true)
}

// StartAlarmClipRecord 在 ZLMediaKit 上启动一段短时（默认 30 秒，最长 60 秒）MP4 告警取证录像。
// 同一条流的并发请求会挂载回调到当前活跃任务，而不会中途打断正在进行的录像。
func (s *Service) StartAlarmClipRecord(ctx context.Context, tenantID, cameraID string, seconds int, maxBytes int64, onComplete func(Camera, []byte, error)) error {
	if seconds <= 0 {
		seconds = 30
	}
	if seconds > 60 {
		seconds = 60
	}
	cam, err := s.getEnabledCamera(ctx, tenantID, cameraID)
	if err != nil {
		return err
	}
	s.ensureZLMRecordPath(ctx)
	app, stream, err := s.ensureStreamActive(ctx, cam, "main")
	if err != nil {
		return err
	}
	if _, err := s.waitStreamAlive(ctx, app, stream, 6, 400*time.Millisecond); err != nil {
		return err
	}

	streamKeyStr := app + "/" + stream
	s.mu.Lock()
	if existing := s.activeClips[streamKeyStr]; existing != nil {
		if onComplete != nil {
			existing.callbacks = append(existing.callbacks, onComplete)
		}
		if maxBytes > existing.maxBytes {
			existing.maxBytes = maxBytes
		}
		s.mu.Unlock()
		return nil
	}
	select {
	case s.clipSem <- struct{}{}:
	default:
		s.mu.Unlock()
		return Invalid("当前同时录像任务已达上限，请稍后重试")
	}
	job := &clipJob{maxBytes: maxBytes}
	if onComplete != nil {
		job.callbacks = []func(Camera, []byte, error){onComplete}
	}
	s.activeClips[streamKeyStr] = job
	s.mu.Unlock()

	releaseJob := func() []func(Camera, []byte, error) {
		s.mu.Lock()
		var cbs []func(Camera, []byte, error)
		if cur := s.activeClips[streamKeyStr]; cur == job {
			cbs = slices.Clone(cur.callbacks)
			delete(s.activeClips, streamKeyStr)
		}
		s.mu.Unlock()
		<-s.clipSem
		return cbs
	}

	period := time.Now().In(model.ReportZone).Format(time.DateOnly)
	beforeSet := map[string]bool{}
	if existing, err := s.zlm.GetMP4RecordFiles(ctx, app, stream, period); err == nil {
		for _, p := range existing {
			beforeSet[p] = true
		}
	}
	if err := s.zlm.StartRecord(ctx, app, stream, seconds); err != nil {
		releaseJob()
		return err
	}
	camMeta := s.decorateCamera(cam)
	go func() {
		var resultData []byte
		var resultErr error
		defer func() {
			for _, cb := range releaseJob() {
				cb(camMeta, resultData, resultErr)
			}
		}()
		timer := time.NewTimer(time.Duration(seconds) * time.Second)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-s.lifeCtx.Done():
			stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = s.zlm.StopRecord(stopCtx, app, stream)
			cancel()
			resultErr = s.lifeCtx.Err()
			return
		}

		stopCtx, cancel := context.WithTimeout(s.lifeCtx, 20*time.Second)
		defer cancel()
		_ = s.zlm.StopRecord(stopCtx, app, stream)

		s.mu.Lock()
		hasCallbacks := len(job.callbacks) > 0
		dlMaxBytes := job.maxBytes
		s.mu.Unlock()
		if !hasCallbacks {
			return
		}
		// 短暂轮询等待 ZLMediaKit 完成临时 MP4 文件封口与重命名。
		var pickedPeriod, pickedFile string
		periods := []string{time.Now().In(model.ReportZone).Format(time.DateOnly)}
		if periods[0] != period {
			periods = append(periods, period)
		}
		for attempt := 0; attempt < 12 && pickedFile == ""; attempt++ {
			if attempt > 0 {
				pollTimer := time.NewTimer(500 * time.Millisecond)
				select {
				case <-pollTimer.C:
				case <-stopCtx.Done():
					pollTimer.Stop()
					resultErr = stopCtx.Err()
					return
				}
			}
			for _, p := range periods {
				files, err := s.zlm.GetMP4RecordFiles(stopCtx, app, stream, p)
				if err != nil {
					continue
				}
				for i := len(files) - 1; i >= 0; i-- {
					name := files[i]
					if strings.HasPrefix(name, ".") || !strings.HasSuffix(strings.ToLower(name), ".mp4") {
						continue
					}
					if p != period || !beforeSet[name] {
						pickedPeriod, pickedFile = p, name
						break
					}
				}
				if pickedFile != "" {
					break
				}
			}
		}
		if pickedFile == "" {
			resultErr = errors.New("未获取到录制的 MP4 文件")
			return
		}
		resultData, resultErr = s.zlm.DownloadMP4Record(stopCtx, app, stream, pickedPeriod, pickedFile, dlMaxBytes)
	}()
	return nil
}
