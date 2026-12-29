package cameras

import (
	"cmp"
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"

	"iot-platform/internal/cameras/gb28181"
	"iot-platform/internal/config"
	"iot-platform/internal/devicescope"
	"iot-platform/internal/netguard"
)

const (
	appGB28181         = "rtp"
	appProxy           = "live"
	maxConcurrentClips = 6
)

type clipJob struct {
	maxBytes  int64
	callbacks []func(Camera, []byte, error)
}

// Service orchestrates camera inventory, GB/T 28181 SIP signaling, ZLMediaKit
// streaming, alarm linkage matching, and snapshot retrieval.
type Service struct {
	cfg    config.CameraConfig
	store  Store
	cipher *Cipher
	tokens *playTokenSigner
	zlm    *ZLMClient
	gb     *gb28181.Server
	policy netguard.Policy
	log    *slog.Logger

	lifeCtx    context.Context
	lifeCancel context.CancelFunc
	clipSem    chan struct{}

	mu            sync.Mutex
	proxyKeys     map[string]string   // "app/stream" -> zlm proxy key
	gbStreams     map[string]bool     // streamID -> active
	activeClips   map[string]*clipJob // "app/stream" -> active clip recording job
	startGroup    singleflight.Group
	rtcSynced     atomic.Bool
	mp4PathSynced atomic.Bool

	alarmLookup   func(ctx context.Context, tenantID, alarmID string) (deviceID, floorID, buildingID, unitID string, err error)
	allowedFloors func(ctx context.Context, tenantID string) map[string]bool
}

// SetToolLookups wires read-only alarm and floor-scope helpers used by the
// cameras module's AI/MCP read-only tools.
func (s *Service) SetToolLookups(
	alarmLookup func(ctx context.Context, tenantID, alarmID string) (deviceID, floorID, buildingID, unitID string, err error),
	allowedFloors func(ctx context.Context, tenantID string) map[string]bool,
) {
	s.alarmLookup = alarmLookup
	s.allowedFloors = allowedFloors
}

func NewService(cfg config.CameraConfig, jwtSecret string, store Store, log *slog.Logger) (*Service, error) {
	if log == nil {
		log = slog.Default()
	}
	cph, err := NewCipher(jwtSecret)
	if err != nil {
		return nil, err
	}
	allowed := make([]netip.Prefix, 0, len(cfg.AllowedCIDRs))
	for _, cidr := range cfg.AllowedCIDRs {
		if cidr == nil {
			continue
		}
		if p, err := netip.ParsePrefix(cidr.String()); err == nil {
			allowed = append(allowed, p)
		}
	}
	lifeCtx, lifeCancel := context.WithCancel(context.Background())
	svc := &Service{
		cfg:         cfg,
		store:       store,
		cipher:      cph,
		tokens:      newPlayTokenSigner(jwtSecret),
		zlm:         NewZLMClient(cfg.ZLMURL, cfg.ZLMSecret),
		policy:      netguard.Policy{Allowed: allowed},
		log:         log,
		lifeCtx:     lifeCtx,
		lifeCancel:  lifeCancel,
		clipSem:     make(chan struct{}, maxConcurrentClips),
		proxyKeys:   map[string]string{},
		gbStreams:   map[string]bool{},
		activeClips: map[string]*clipJob{},
	}
	if cfg.GB28181Configured() {
		gbSrv, err := gb28181.NewServer(gb28181.Config{
			SIPID:           cfg.SIPID,
			SIPDomain:       cfg.SIPDomain,
			SIPHost:         cfg.SIPHost,
			SIPPort:         cfg.SIPPort,
			DefaultPassword: cfg.SIPPassword,
			RequireAuth:     true,
		}, gb28181.Callbacks{
			LookupDevice: svc.lookupGBDeviceForSIP,
			OnRegister:   svc.onGBRegister,
			OnHeartbeat:  svc.onGBHeartbeat,
			OnCatalog:    svc.onGBCatalog,
		}, log)
		if err != nil {
			log.Warn("gb28181 sip server disabled due to init error", "error", err)
		} else {
			svc.gb = gbSrv
		}
	}
	return svc, nil
}

// Start launches the optional GB/T 28181 SIP server and syncs rtc.externIP to ZLMediaKit.
func (s *Service) Start(ctx context.Context) {
	if ctx != nil {
		context.AfterFunc(ctx, s.lifeCancel)
	}
	if s.gb != nil {
		s.gb.Start(ctx)
	}
	if s.MediaConfigured() && s.cfg.ZLMWebRTCHost != "" {
		go s.syncZLMWebRTCHost(ctx)
	}
}

func (s *Service) syncZLMWebRTCHost(ctx context.Context) {
	if s.cfg.ZLMWebRTCHost == "" || s.rtcSynced.Load() || !s.MediaConfigured() {
		return
	}
	if err := s.zlm.SetServerConfig(ctx, map[string]string{"rtc.externIP": s.cfg.ZLMWebRTCHost}); err != nil {
		s.log.Warn("sync zlm rtc.externIP failed (will retry on first playback)", "externIP", s.cfg.ZLMWebRTCHost, "error", err)
		return
	}
	s.rtcSynced.Store(true)
	s.log.Info("synced zlm rtc.externIP", "externIP", s.cfg.ZLMWebRTCHost)
}

// Close cancels background clip tasks, sends SIP BYE for all active streams, and closes SIP sockets.
func (s *Service) Close() {
	if s.lifeCancel != nil {
		s.lifeCancel()
	}
	if s.gb != nil {
		s.gb.Close()
	}
}

func (s *Service) MediaConfigured() bool   { return s.zlm != nil && s.zlm.Configured() }
func (s *Service) GB28181Configured() bool { return s.gb != nil }
func (s *Service) Config() config.CameraConfig {
	return s.cfg
}
func (s *Service) ZLM() *ZLMClient { return s.zlm }

// VerifyWebhookSecret checks the shared secret sent by ZLMediaKit webhook callbacks.
// Fails closed when IOT_ZLM_SECRET is unset.
func (s *Service) VerifyWebhookSecret(got string) bool {
	want := strings.TrimSpace(s.cfg.ZLMSecret)
	if want == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(strings.TrimSpace(got)), []byte(want)) == 1
}

// VerifyPlayToken parses and validates a short-lived playback JWT.
func (s *Service) VerifyPlayToken(token string) (PlayTokenClaims, error) {
	return s.tokens.Verify(token)
}

// ValidatePullURL checks scheme and SSRF allowlist for RTSP/RTMP/HLS/FLV URLs.
func (s *Service) ValidatePullURL(accessType, raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return Invalid("流地址不能为空")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return Invalid("流地址格式无效")
	}
	scheme := strings.ToLower(u.Scheme)
	switch accessType {
	case AccessTypeRTSP:
		if scheme != "rtsp" && scheme != "rtsps" {
			return Invalid("RTSP 摄像头流地址必须以 rtsp:// 或 rtsps:// 开头")
		}
	case AccessTypeRTMP:
		if scheme != "rtmp" && scheme != "rtmps" {
			return Invalid("RTMP 摄像头流地址必须以 rtmp:// 或 rtmps:// 开头")
		}
	case AccessTypeHLS, AccessTypeFLV:
		if scheme != "http" && scheme != "https" {
			return Invalid("HLS/FLV 流地址必须以 http:// 或 https:// 开头")
		}
	default:
		return Invalid("不支持的流协议类型")
	}
	host := u.Hostname()
	if host == "" {
		return Invalid("流地址缺少主机地址")
	}
	if s.cfg.ZLMURL != "" {
		if zu, err := url.Parse(s.cfg.ZLMURL); err == nil && strings.EqualFold(zu.Hostname(), host) {
			return Invalid("流地址不能指向平台流媒体网关自身")
		}
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		if !s.policy.AllowedAddr(addr) {
			return Invalid(fmt.Sprintf("%s：%s", netguard.ErrDenied.Error(), host))
		}
		return nil
	}
	if strings.EqualFold(host, "localhost") || strings.HasSuffix(strings.ToLower(host), ".local") {
		return Invalid(fmt.Sprintf("%s：%s", netguard.ErrDenied.Error(), host))
	}
	// Resolve hostname with a bounded timeout to verify every target IP against IOT_CAMERA_ALLOWED_CIDRS (fail-closed).
	lookupCtx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	addrs, err := net.DefaultResolver.LookupIPAddr(lookupCtx, host)
	if err != nil || len(addrs) == 0 {
		return Invalid(fmt.Sprintf("无法解析流地址主机名 %q，请填写允许网段内的 IP 或可解析域名", host))
	}
	for _, ipAddr := range addrs {
		if addr, ok := netip.AddrFromSlice(ipAddr.IP); ok {
			if !s.policy.AllowedAddr(addr) {
				return Invalid(fmt.Sprintf("%s：%s (%s)", netguard.ErrDenied.Error(), host, addr.String()))
			}
		}
	}
	return nil
}

// --- GB/T 28181 SIP callbacks ---

func (s *Service) lookupGBDeviceForSIP(ctx context.Context, gbDeviceID string) (gb28181.DeviceAuth, error) {
	dev, err := s.store.FindGBDeviceByCode(ctx, gbDeviceID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return gb28181.DeviceAuth{Allowed: false}, nil
		}
		return gb28181.DeviceAuth{}, err
	}
	if !dev.Enabled {
		return gb28181.DeviceAuth{Allowed: false}, nil
	}
	pass, err := s.cipher.Open(dev.TenantID, dev.ID, dev.PasswordEnc)
	if err != nil {
		return gb28181.DeviceAuth{}, err
	}
	return gb28181.DeviceAuth{Allowed: true, Password: pass}, nil
}

func (s *Service) onGBRegister(ctx context.Context, gbDeviceID, remoteIP string, remotePort int, online bool) {
	dev, err := s.store.FindGBDeviceByCode(ctx, gbDeviceID)
	if err != nil {
		return
	}
	status := StatusOffline
	if online {
		status = StatusOnline
	}
	now := time.Now().UnixMilli()
	if err := s.store.UpdateGBDeviceRuntime(ctx, dev.ID, remoteIP, remotePort, status, now); err != nil {
		s.log.Warn("update gb device register runtime failed", "gbDeviceId", gbDeviceID, "error", err)
		return
	}
	if !online {
		_ = s.store.UpdateGBDeviceCamerasStatus(ctx, gbDeviceID, StatusOffline, now)
	}
}

func (s *Service) onGBHeartbeat(ctx context.Context, gbDeviceID, remoteIP string, remotePort int) {
	dev, err := s.store.FindGBDeviceByCode(ctx, gbDeviceID)
	if err != nil || !dev.Enabled || dev.RemoteIP == "" || remoteIP != dev.RemoteIP {
		return
	}
	now := time.Now().UnixMilli()
	_ = s.store.UpdateGBDeviceRuntime(ctx, dev.ID, remoteIP, remotePort, StatusOnline, now)
}

func (s *Service) onGBCatalog(ctx context.Context, gbDeviceID, remoteIP string, channels []gb28181.CatalogChannel) {
	dev, err := s.store.FindGBDeviceByCode(ctx, gbDeviceID)
	if err != nil || !dev.Enabled || dev.Status != StatusOnline || dev.RemoteIP == "" || remoteIP != dev.RemoteIP {
		return
	}
	now := time.Now().UnixMilli()
	for _, ch := range channels {
		if ch.DeviceID == "" {
			continue
		}
		// Skip parent NVR record when multiple child channels are present.
		if len(channels) > 1 && ch.DeviceID == gbDeviceID && ch.Parental == "1" {
			continue
		}
		name := ch.Name
		if name == "" {
			name = fmt.Sprintf("%s-%s", dev.Name, ch.DeviceID)
		}
		status := StatusOnline
		if strings.EqualFold(ch.Status, "OFF") || strings.EqualFold(ch.Status, "OFFLINE") {
			status = StatusOffline
		}
		cam := Camera{
			ID:            NewID("cam"),
			TenantID:      dev.TenantID,
			Name:          name,
			Code:          ch.DeviceID,
			AccessType:    AccessTypeGB28181,
			GBDeviceID:    dev.GBDeviceID,
			GBChannelID:   ch.DeviceID,
			Vendor:        cmp.Or(ch.Manufacturer, dev.Vendor),
			SiteID:        dev.SiteID,
			BuildingID:    dev.BuildingID,
			Status:        status,
			LastCheckedAt: now,
			Enabled:       true,
			CreatedAt:     now,
			UpdatedAt:     now,
		}
		if _, err := s.store.UpsertGBChannel(ctx, cam); err != nil {
			s.log.Warn("upsert gb catalog channel failed", "gbDeviceId", gbDeviceID, "channelId", ch.DeviceID, "error", err)
		}
	}
}

func (s *Service) MarkExpiredGBDevicesOffline(ctx context.Context) error {
	expiry := s.cfg.HeartbeatExpiry
	if expiry <= 0 {
		expiry = 180
	}
	cutoff := time.Now().Add(-time.Duration(expiry) * time.Second).UnixMilli()
	expiredCodes, err := s.store.MarkExpiredGBDevicesOffline(ctx, cutoff)
	if err != nil {
		return err
	}
	now := time.Now().UnixMilli()
	for _, code := range expiredCodes {
		_ = s.store.UpdateGBDeviceCamerasStatus(ctx, code, StatusOffline, now)
	}
	return nil
}

// --- GBDevice CRUD ---

func (s *Service) ListGBDevices(ctx context.Context, tenantID string) ([]GBDevice, error) {
	items, err := s.store.ListGBDevices(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	for i := range items {
		items[i].HasPassword = items[i].PasswordEnc != ""
		items[i].PasswordEnc = ""
	}
	return items, nil
}

type SaveGBDeviceInput struct {
	ID         string `json:"id"`
	GBDeviceID string `json:"gbDeviceId"`
	Name       string `json:"name"`
	Vendor     string `json:"vendor"`
	Transport  string `json:"transport"`
	Password   string `json:"password"`
	SiteID     string `json:"siteId"`
	BuildingID string `json:"buildingId"`
	Enabled    *bool  `json:"enabled"`
}

func (s *Service) SaveGBDevice(ctx context.Context, tenantID string, in SaveGBDeviceInput) (GBDevice, error) {
	in.GBDeviceID = strings.TrimSpace(in.GBDeviceID)
	in.Name = strings.TrimSpace(in.Name)
	if !ValidGBCode(in.GBDeviceID) {
		return GBDevice{}, Invalid("国标设备编号须为 10~20 位数字")
	}
	if in.Name == "" {
		return GBDevice{}, Invalid("设备名称不能为空")
	}
	transport := strings.TrimSpace(in.Transport)
	if transport == "" {
		transport = TransportTCPPassive
	}
	if transport != TransportTCPPassive && transport != TransportUDP {
		return GBDevice{}, Invalid("传输模式仅支持 tcp_passive 或 udp")
	}
	now := time.Now().UnixMilli()
	var existing GBDevice
	var err error
	if in.ID != "" {
		existing, err = s.store.GetGBDevice(ctx, tenantID, in.ID)
		if err != nil {
			return GBDevice{}, err
		}
	} else {
		existing = GBDevice{
			ID:        NewID("gbd"),
			TenantID:  tenantID,
			Status:    StatusOffline,
			Enabled:   true,
			CreatedAt: now,
		}
	}
	existing.GBDeviceID = in.GBDeviceID
	existing.Name = in.Name
	existing.Vendor = strings.TrimSpace(in.Vendor)
	existing.Transport = transport
	existing.SiteID = strings.TrimSpace(in.SiteID)
	existing.BuildingID = strings.TrimSpace(in.BuildingID)
	if in.Enabled != nil {
		existing.Enabled = *in.Enabled
	}
	if strings.TrimSpace(in.Password) != "" {
		sealed, err := s.cipher.Seal(tenantID, existing.ID, strings.TrimSpace(in.Password))
		if err != nil {
			return GBDevice{}, err
		}
		existing.PasswordEnc = sealed
	}
	existing.UpdatedAt = now

	saved, err := s.store.SaveGBDevice(ctx, existing)
	if err != nil {
		return GBDevice{}, err
	}
	saved.HasPassword = saved.PasswordEnc != ""
	saved.PasswordEnc = ""
	return saved, nil
}

func (s *Service) DeleteGBDevice(ctx context.Context, tenantID, id string) error {
	dev, err := s.store.GetGBDevice(ctx, tenantID, id)
	if err != nil {
		return err
	}
	if err := s.store.DeleteGBDevice(ctx, tenantID, id); err != nil {
		return err
	}
	_ = s.store.UpdateGBDeviceCamerasStatus(ctx, dev.GBDeviceID, StatusOffline, time.Now().UnixMilli())
	return nil
}

func (s *Service) SyncGBCatalog(ctx context.Context, tenantID, id string) error {
	if s.gb == nil {
		return ErrGBUnavailable
	}
	dev, err := s.store.GetGBDevice(ctx, tenantID, id)
	if err != nil {
		return err
	}
	if dev.Status != StatusOnline || dev.RemoteIP == "" || dev.RemotePort <= 0 {
		return ErrDeviceOffline
	}
	return s.gb.QueryCatalog(ctx, dev.GBDeviceID, dev.RemoteIP, dev.RemotePort)
}

// --- Camera CRUD ---

func (s *Service) decorateCamera(cam Camera) Camera {
	cam.HasStreamURL = cam.StreamURLEnc != ""
	cam.HasSubStreamURL = cam.SubStreamURLEnc != ""
	if cam.StreamURLEnc != "" {
		if plain, err := s.cipher.Open(cam.TenantID, cam.ID, cam.StreamURLEnc); err == nil {
			cam.StreamURL = MaskStreamURL(plain)
		}
	}
	if cam.SubStreamURLEnc != "" {
		if plain, err := s.cipher.Open(cam.TenantID, cam.ID, cam.SubStreamURLEnc); err == nil {
			cam.SubStreamURL = MaskStreamURL(plain)
		}
	}
	cam.StreamURLEnc = ""
	cam.SubStreamURLEnc = ""
	return cam
}

func (s *Service) ListCameras(ctx context.Context, filter CameraFilter) ([]Camera, error) {
	items, err := s.store.ListCameras(ctx, filter)
	if err != nil {
		return nil, err
	}
	for i := range items {
		items[i] = s.decorateCamera(items[i])
	}
	return items, nil
}

func (s *Service) GetCamera(ctx context.Context, tenantID, id string) (Camera, error) {
	cam, err := s.store.GetCamera(ctx, tenantID, id)
	if err != nil {
		return Camera{}, err
	}
	return s.decorateCamera(cam), nil
}

type SaveCameraInput struct {
	ID            string   `json:"id"`
	Name          string   `json:"name"`
	Code          string   `json:"code"`
	AccessType    string   `json:"accessType"`
	GBDeviceID    string   `json:"gbDeviceId"`
	GBChannelID   string   `json:"gbChannelId"`
	StreamURL     string   `json:"streamUrl"`
	SubStreamURL  string   `json:"subStreamUrl"`
	Vendor        string   `json:"vendor"`
	SiteID        string   `json:"siteId"`
	BuildingID    string   `json:"buildingId"`
	FloorID       string   `json:"floorId"`
	X             *float64 `json:"x"`
	Y             *float64 `json:"y"`
	ClearPosition bool     `json:"-"`
	Enabled       *bool    `json:"enabled"`
}

func (s *Service) prepareStreamURL(tenantID, camID, prevAccessType, accessType, rawURL, existingEnc string, required bool) (string, error) {
	if rawURL = strings.TrimSpace(rawURL); rawURL != "" {
		if err := s.ValidatePullURL(accessType, rawURL); err != nil {
			return "", err
		}
		return s.cipher.Seal(tenantID, camID, rawURL)
	}
	if existingEnc == "" {
		if required {
			return "", Invalid("请填写主码流地址")
		}
		return "", nil
	}
	if prevAccessType != "" && prevAccessType != accessType {
		plain, err := s.cipher.Open(tenantID, camID, existingEnc)
		if err != nil {
			return "", err
		}
		if err := s.ValidatePullURL(accessType, plain); err != nil {
			return "", err
		}
	}
	return existingEnc, nil
}

func (s *Service) SaveCamera(ctx context.Context, tenantID string, in SaveCameraInput) (Camera, error) {
	in.Name = strings.TrimSpace(in.Name)
	in.AccessType = strings.ToLower(strings.TrimSpace(in.AccessType))
	if in.AccessType == "" {
		in.AccessType = AccessTypeRTSP
	}
	if in.Name == "" {
		return Camera{}, Invalid("摄像头名称不能为空")
	}
	if !ValidAccessType(in.AccessType) {
		return Camera{}, Invalid("接入类型仅支持 gb28181、rtsp、rtmp、hls 或 flv")
	}
	now := time.Now().UnixMilli()
	var existing Camera
	var err error
	if in.ID != "" {
		existing, err = s.store.GetCamera(ctx, tenantID, in.ID)
		if err != nil {
			return Camera{}, err
		}
	} else {
		existing = Camera{
			ID:        NewID("cam"),
			TenantID:  tenantID,
			Status:    StatusUnknown,
			Enabled:   true,
			CreatedAt: now,
		}
	}

	prevAccessType := existing.AccessType
	existing.Name = in.Name
	existing.Code = strings.TrimSpace(in.Code)
	existing.AccessType = in.AccessType
	existing.Vendor = strings.TrimSpace(in.Vendor)
	existing.SiteID = strings.TrimSpace(in.SiteID)
	existing.BuildingID = strings.TrimSpace(in.BuildingID)
	in.FloorID = strings.TrimSpace(in.FloorID)
	if (in.X != nil) != (in.Y != nil) {
		return Camera{}, Invalid("平面图坐标 X 与 Y 须同时提供或同时留空")
	}
	if in.X != nil && in.Y != nil {
		if math.IsNaN(*in.X) || math.IsInf(*in.X, 0) || *in.X < 0 || *in.X > 1 ||
			math.IsNaN(*in.Y) || math.IsInf(*in.Y, 0) || *in.Y < 0 || *in.Y > 1 {
			return Camera{}, Invalid("平面图坐标 X 与 Y 须在 0 到 1 之间")
		}
	}
	if in.X != nil || in.ClearPosition || existing.FloorID != in.FloorID {
		existing.X, existing.Y = in.X, in.Y
	}
	existing.FloorID = in.FloorID
	if in.Enabled != nil {
		existing.Enabled = *in.Enabled
	}

	if in.AccessType == AccessTypeGB28181 {
		in.GBDeviceID = strings.TrimSpace(in.GBDeviceID)
		in.GBChannelID = strings.TrimSpace(in.GBChannelID)
		if !ValidGBCode(in.GBDeviceID) || !ValidGBCode(in.GBChannelID) {
			return Camera{}, Invalid("国标摄像头须填写 10~20 位国标设备编号与通道编号")
		}
		existing.GBDeviceID = in.GBDeviceID
		existing.GBChannelID = in.GBChannelID
	} else {
		existing.StreamURLEnc, err = s.prepareStreamURL(tenantID, existing.ID, prevAccessType, in.AccessType, in.StreamURL, existing.StreamURLEnc, true)
		if err != nil {
			return Camera{}, err
		}
		existing.SubStreamURLEnc, err = s.prepareStreamURL(tenantID, existing.ID, prevAccessType, in.AccessType, in.SubStreamURL, existing.SubStreamURLEnc, false)
		if err != nil {
			return Camera{}, err
		}
	}
	existing.UpdatedAt = now
	saved, err := s.store.SaveCamera(ctx, existing)
	if err != nil {
		return Camera{}, err
	}
	return s.decorateCamera(saved), nil
}

func (s *Service) DeleteCamera(ctx context.Context, tenantID, id string) error {
	return s.store.DeleteCamera(ctx, tenantID, id)
}

// --- Bindings & 3-level Alarm Linkage ---

type BindingInput struct {
	TargetType string `json:"targetType"`
	TargetID   string `json:"targetId"`
	Priority   int    `json:"priority"`
	AutoPopup  bool   `json:"autoPopup"`
}

func (s *Service) ListBindings(ctx context.Context, tenantID, cameraID string) ([]CameraBinding, error) {
	if _, err := s.store.GetCamera(ctx, tenantID, cameraID); err != nil {
		return nil, err
	}
	return s.store.ListCameraBindings(ctx, tenantID, cameraID)
}

func (s *Service) ListTenantBindings(ctx context.Context, tenantID string) ([]CameraBinding, error) {
	return s.store.ListTenantBindings(ctx, tenantID)
}

func (s *Service) ReplaceBindings(ctx context.Context, tenantID, cameraID string, inputs []BindingInput) ([]CameraBinding, error) {
	if _, err := s.store.GetCamera(ctx, tenantID, cameraID); err != nil {
		return nil, err
	}
	now := time.Now().UnixMilli()
	seen := map[string]bool{}
	out := make([]CameraBinding, 0, len(inputs))
	for _, in := range inputs {
		tt := strings.ToLower(strings.TrimSpace(in.TargetType))
		tid := strings.TrimSpace(in.TargetID)
		if !ValidBindTargetType(tt) || tid == "" {
			return nil, Invalid("联动绑定目标类型或目标编号无效")
		}
		key := tt + "\x00" + tid
		if seen[key] {
			continue
		}
		seen[key] = true
		prio := in.Priority
		if prio <= 0 {
			prio = 100
		}
		out = append(out, CameraBinding{
			ID:         NewID("cb"),
			TenantID:   tenantID,
			CameraID:   cameraID,
			TargetType: tt,
			TargetID:   tid,
			Priority:   prio,
			AutoPopup:  in.AutoPopup,
			CreatedAt:  now,
		})
	}
	return s.store.ReplaceCameraBindings(ctx, tenantID, cameraID, out)
}

// CameraBindingsMatchScope reports whether any binding references a device or unit permitted by scope.
func CameraBindingsMatchScope(scope devicescope.Scope, bindings []CameraBinding) bool {
	for _, b := range bindings {
		switch b.TargetType {
		case BindDevice:
			if scope.Has(b.TargetID) {
				return true
			}
		case BindUnit:
			if scope.Units[b.TargetID] {
				return true
			}
		}
	}
	return false
}

// FilterScopedCameras narrows cameras to those visible under the caller's devicescope.
func (s *Service) FilterScopedCameras(ctx context.Context, tenantID string, items []Camera, allowedFloors func(ctx context.Context, tenantID string) map[string]bool) ([]Camera, error) {
	scope, ok := devicescope.FromContext(ctx)
	if !ok || scope.All {
		return items, nil
	}
	if scope.Tenant != tenantID {
		return []Camera{}, nil
	}
	allBindings, err := s.store.ListTenantBindings(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	byCam := make(map[string][]CameraBinding, len(allBindings))
	for _, b := range allBindings {
		byCam[b.CameraID] = append(byCam[b.CameraID], b)
	}
	var floors map[string]bool
	if allowedFloors != nil {
		floors = allowedFloors(ctx, tenantID)
	}
	filtered := make([]Camera, 0, len(items))
	for _, cam := range items {
		if (cam.SiteID != "" && scope.Units[cam.SiteID]) || (cam.FloorID != "" && floors[cam.FloorID]) || CameraBindingsMatchScope(scope, byCam[cam.ID]) {
			filtered = append(filtered, cam)
		}
	}
	return filtered, nil
}

// MatchAlarmCameras resolves linked cameras using 4-tier fallback:
// 1) explicit device bindings, 2) floor bindings & cameras placed on the same floor,
// 3) building bindings & same-building cameras (when tiers 1-2 returned none),
// 4) explicit unit bindings (when tiers 1-3 returned none). Caps at 4 cameras.
func (s *Service) MatchAlarmCameras(ctx context.Context, tenantID, deviceID, floorID, buildingID, unitID string) ([]LinkedCamera, error) {
	const maxLinked = 4
	allCameras, allBindings, err := s.store.MatchAlarmCandidates(ctx, tenantID, deviceID, floorID, buildingID, unitID)
	if err != nil {
		return nil, err
	}
	camByID := make(map[string]Camera, len(allCameras))
	for _, cam := range allCameras {
		if cam.Enabled {
			camByID[cam.ID] = cam
		}
	}
	if len(camByID) == 0 {
		return []LinkedCamera{}, nil
	}

	seen := map[string]bool{}
	result := make([]LinkedCamera, 0, maxLinked)
	appendCamera := func(cam Camera, matchSource string, priority int, autoPopup bool) {
		if len(result) >= maxLinked || seen[cam.ID] {
			return
		}
		seen[cam.ID] = true
		result = append(result, LinkedCamera{
			Camera:      s.decorateCamera(cam),
			MatchSource: matchSource,
			Priority:    priority,
			AutoPopup:   autoPopup,
		})
	}
	appendFromBindings := func(targetType, targetID, matchSource string) {
		if targetID == "" || len(result) >= maxLinked {
			return
		}
		for _, b := range allBindings {
			if len(result) >= maxLinked {
				return
			}
			if b.TargetType != targetType || b.TargetID != targetID {
				continue
			}
			if cam, ok := camByID[b.CameraID]; ok {
				appendCamera(cam, matchSource, b.Priority, b.AutoPopup)
			}
		}
	}

	appendFromBindings(BindDevice, deviceID, "device")
	appendFromBindings(BindFloor, floorID, "floor")
	if floorID != "" && len(result) < maxLinked {
		for _, cam := range allCameras {
			if cam.Enabled && cam.FloorID == floorID {
				appendCamera(cam, "floor_point", 200, true)
			}
		}
	}
	if len(result) == 0 && buildingID != "" {
		appendFromBindings(BindBuilding, buildingID, "building")
		if len(result) == 0 {
			for _, cam := range allCameras {
				if cam.Enabled && cam.BuildingID == buildingID {
					appendCamera(cam, "building", 300, false)
				}
			}
		}
	}
	if len(result) == 0 && unitID != "" {
		appendFromBindings(BindUnit, unitID, "unit")
	}
	return result, nil
}
