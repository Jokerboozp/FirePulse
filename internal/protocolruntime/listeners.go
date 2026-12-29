package protocolruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"iot-platform/internal/model"
	"iot-platform/internal/parser"
	"iot-platform/internal/protocolworker"
)

const (
	listenerMaxBuffer = protocolworker.MaxFrameBytes
	listenerMaxState  = 64 << 10
	// DefaultListenerMaxSessions bounds concurrent devices per listener; one
	// fire-alarm transmission device holds one session. Each session holds
	// one file descriptor, so the process limit (ulimit -n) must exceed it.
	DefaultListenerMaxSessions = 20000
	listenerIdle               = 2 * time.Minute
	listenerFrameTimeout       = 30 * time.Second
)

type listenerCall func(context.Context, string, model.ProtocolRelease, protocolworker.Request) (protocolworker.Response, error)

// Listeners owns generic TCP/UDP sockets. Protocol packages own framing,
// session state and wire encoding; the host owns tenant/product identity and
// only acknowledges an incoming frame after the ingest callback succeeds.
type Listeners struct {
	allowedCIDRs       []string
	connectionMu       sync.Mutex
	connectionCounts   map[string]int
	connectionReporter func(context.Context, string, string, string, bool, int64) error
	repo               Store
	root               string
	ingest             IngestFunc
	log                *slog.Logger
	call               listenerCall
	workers            chan struct{}
	mu                 sync.Mutex
	hosts              map[string]*protocolListener
	failures           map[string]string
	registerMu         sync.Mutex
	once               sync.Once
	maxSessions        int
	// rejected counts connections and datagram peers refused at the session limit.
	rejected     atomic.Int64
	lastRejectAt atomic.Int64
	// dropped counts frames dropped for a transient ingest failure
	// (backpressure, storage or queue outage); the session stays open.
	dropped atomic.Int64
	// checks caches profile and product state for frame admission.
	checks admissionCache
}

// DroppedFrames is the number of frames dropped for transient ingest failures.
func (r *Listeners) DroppedFrames() int64 { return r.dropped.Load() }

// transientFrameError marks a frame that was dropped because ingest failed
// for a reason retrying can fix. The device gets no reply and retransmits.
type transientFrameError struct{ error }

func (e transientFrameError) Unwrap() error { return e.error }

// SetMaxSessions sets the per-listener session limit; values below 1 keep the default.
func (r *Listeners) SetMaxSessions(n int) {
	if n > 0 {
		r.maxSessions = n
	}
}

// RejectedSessions is the number of peers refused because a listener was full.
func (r *Listeners) RejectedSessions() int64 { return r.rejected.Load() }

func (r *Listeners) sessionLimit() int {
	if r.maxSessions > 0 {
		return r.maxSessions
	}
	return DefaultListenerMaxSessions
}

// refuse records a peer turned away at the session limit, logging at most
// once every ten seconds so a connection storm does not flood the log.
func (r *Listeners) refuse(p model.DeviceAccessProfile, remote string) {
	total := r.rejected.Add(1)
	now := time.Now().UnixMilli()
	last := r.lastRejectAt.Load()
	if now-last < 10_000 || !r.lastRejectAt.CompareAndSwap(last, now) || r.log == nil {
		return
	}
	r.log.Warn("protocol listener is full; refusing new peers", "profile", p.ID, "network", p.Network, "port", p.Port, "maxSessions", r.sessionLimit(), "remote", remote, "rejectedTotal", total)
}

type protocolListener struct {
	lastAcceptedAt int64
	lastError      string
	owner          *Listeners
	ctx            context.Context
	cancel         context.CancelFunc
	mu             sync.Mutex
	profile        atomic.Pointer[model.DeviceAccessProfile]
	tcp            net.Listener
	udp            net.PacketConn
	sessions       map[string]*listenerSession
	identified     map[string]*listenerSession
}

type listenerSession struct {
	commandChild *model.ManagedDevice
	childRelease model.ProtocolRelease
	host         *protocolListener
	remote       string
	conn         net.Conn
	addr         net.Addr
	packets      chan []byte
	done         chan struct{}
	once         sync.Once
	polling      atomic.Bool
	ioMu         sync.Mutex
	mu           sync.Mutex
	closed       bool
	deviceID     string
	state        json.RawMessage
	release      model.ProtocolRelease
	partial      bool
	frameStarted time.Time
	lastSeen     time.Time
	pending      map[string]chan commandResult
	commandBusy  bool
}

type commandResult struct {
	value map[string]any
	err   error
}

func NewListeners(repo Store, root string, ingest IngestFunc, log *slog.Logger) *Listeners {
	return &Listeners{repo: repo, root: root, ingest: ingest, log: log, call: protocolworker.Call, workers: make(chan struct{}, 32), hosts: make(map[string]*protocolListener), failures: make(map[string]string)}
}

func (r *Listeners) Start(ctx context.Context) {
	r.once.Do(func() {
		go func() {
			r.reconcile(ctx)
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			defer r.stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					r.reconcile(ctx)
				}
			}
		}()
	})
}

func listenerKey(tenant, profile string) string { return tenant + "\x00" + profile }

// Status reports the sockets in this process, without overwriting profile
// configuration when an operator edits or disables it concurrently.
func (r *Listeners) Status(tenant, profile string) (string, string, int64) {
	key := listenerKey(tenant, profile)
	r.mu.Lock()
	h, failure := r.hosts[key], r.failures[key]
	r.mu.Unlock()
	if h == nil {
		if failure != "" {
			return "ERROR", failure, 0
		}
		return "PENDING", "", 0
	}
	p := h.snapshot()
	if _, err := r.release(h.ctx, p); err != nil {
		return "ERROR", err.Error(), 0
	}
	h.mu.Lock()
	last, lastError, sessionCount := h.lastAcceptedAt, h.lastError, len(h.sessions)
	h.mu.Unlock()
	if p.ConnectionMode == "dial" {
		if sessionCount == 0 {
			return "CONNECTING", lastError, last
		}
		return "CONNECTED", "", last
	}
	return "LISTENING", lastError, last
}

func (r *Listeners) reconcile(ctx context.Context) {
	profiles, err := r.repo.ListDeviceAccessProfiles(ctx, "")
	if err != nil {
		r.warn("list protocol listeners", err)
		return
	}
	products, err := r.repo.ListListenerProducts(ctx)
	if err != nil {
		r.warn("list product listeners", err)
		return
	}
	for _, prod := range products {
		if profile, ok := prod.ListenerProfile(); ok {
			profiles = append(profiles, profile)
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	wanted := make(map[string]bool)
	for _, p := range profiles {
		if !p.Enabled || p.EdgeNodeID != "" || !strings.EqualFold(p.Mode, "listener") {
			continue
		}
		p.Network = strings.ToLower(strings.TrimSpace(p.Network))
		key := listenerKey(p.TenantID, p.ID)
		wanted[key] = true
		if current := r.hosts[key]; current != nil {
			old := current.snapshot()
			unchanged := current.ctx.Err() == nil && old.ConnectionMode == p.ConnectionMode && old.Host == p.Host && old.Port == p.Port && old.Network == p.Network && old.ProductID == p.ProductID && old.DeviceID == p.DeviceID
			if unchanged {
				current.setProfile(p)
				if len(p.Queries) > 0 {
					current.startPolling()
				}
				continue
			}
			current.stop()
			delete(r.hosts, key)
		}
		if model.ValidateProtocolAccess(p) != nil || p.TenantID == "" || p.ProductID == "" || p.Port < 1 || p.Port > 65535 || (p.Network != "tcp" && p.Network != "udp") {
			r.warn("invalid protocol listener profile", fmt.Errorf("profile %s", p.ID))
			continue
		}
		if _, err := r.release(ctx, p); err != nil {
			r.failures[key] = err.Error()
			r.warn("protocol listener binding", err)
			continue
		}
		hostCtx, cancel := context.WithCancel(ctx)
		h := &protocolListener{owner: r, ctx: hostCtx, cancel: cancel, sessions: make(map[string]*listenerSession), identified: make(map[string]*listenerSession)}
		h.setProfile(p)
		address := net.JoinHostPort(p.Host, strconv.Itoa(p.Port))
		if p.ConnectionMode == "dial" {
			err = nil
		} else if p.Network == "tcp" {
			h.tcp, err = net.Listen("tcp", address)
		} else {
			h.udp, err = net.ListenPacket("udp", address)
		}
		if err != nil {
			cancel()
			r.failures[key] = err.Error()
			r.warn("open protocol listener", fmt.Errorf("profile %s: %w", p.ID, err))
			continue
		}
		context.AfterFunc(hostCtx, h.stop)
		r.hosts[key] = h
		delete(r.failures, key)
		if p.ConnectionMode == "dial" {
			go h.dial()
		} else if h.tcp != nil {
			go h.accept()
		} else {
			go h.receiveUDP()
		}
	}
	for key, h := range r.hosts {
		if !wanted[key] {
			h.stop()
			delete(r.hosts, key)
		}
	}
	for key := range r.failures {
		if !wanted[key] {
			delete(r.failures, key)
		}
	}
}

func (r *Listeners) stop() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, h := range r.hosts {
		h.stop()
		delete(r.hosts, key)
	}
}

func (r *Listeners) warn(message string, err error) {
	if r.log != nil {
		r.log.Warn(message, "error", err)
	}
}

func (r *Listeners) release(ctx context.Context, p model.DeviceAccessProfile) (model.ProtocolRelease, error) {
	bindingKey := p.TenantID + "\x00" + p.ProductID
	binding, ok := cacheGet(&r.checks.mu, &r.checks.bindings, bindingKey)
	if !ok {
		var err error
		binding, err = r.repo.GetProductProtocolBinding(ctx, p.TenantID, p.ProductID)
		if err != nil {
			return model.ProtocolRelease{}, fmt.Errorf("product binding: %w", err)
		}
		cachePut(&r.checks.mu, &r.checks.bindings, bindingKey, binding)
	}
	releaseKey := p.TenantID + "\x00" + binding.ProtocolID + "\x00" + binding.Version
	release, ok := cacheGet(&r.checks.mu, &r.checks.releases, releaseKey)
	if !ok {
		var err error
		release, err = r.repo.GetProtocolRelease(ctx, p.TenantID, binding.ProtocolID, binding.Version)
		if err != nil {
			return release, err
		}
		cachePut(&r.checks.mu, &r.checks.releases, releaseKey, release)
	}
	if release.Status != "PUBLISHED" {
		return release, errors.New("listener protocol release is not published")
	}
	if release.ParserType != parser.GoProtocolParserName || release.Artifact["runtime"] != protocolworker.Runtime || !protocolworker.HasCapability(release, "ingress") {
		return release, errors.New("listener requires a complete Go protocol package")
	}
	if !strings.EqualFold(release.Transport, p.Network) && release.Transport != "TCP_UDP" {
		return release, errors.New("listener network does not match bound protocol transport")
	}
	return release, nil
}

func (h *protocolListener) setProfile(p model.DeviceAccessProfile) {
	copyProfile := p
	h.profile.Store(&copyProfile)
}

func (h *protocolListener) snapshot() model.DeviceAccessProfile {
	if p := h.profile.Load(); p != nil {
		return *p
	}
	return model.DeviceAccessProfile{}
}

func baseIdleTimeout(seconds int) time.Duration {
	if seconds <= 0 {
		return listenerIdle
	}
	return time.Duration(seconds) * time.Second
}

func (h *protocolListener) tcpIdleTimeout() time.Duration {
	p := h.snapshot()
	var maxInterval time.Duration
	for _, q := range p.Queries {
		if q.IntervalSec > 0 {
			maxInterval = max(maxInterval, time.Duration(q.IntervalSec)*time.Second)
		}
	}
	return baseIdleTimeout(p.IdleTimeoutSec) + maxInterval
}

func (h *protocolListener) snapshotSessions() []*listenerSession {
	h.mu.Lock()
	defer h.mu.Unlock()
	sessions := make([]*listenerSession, 0, len(h.sessions))
	for _, s := range h.sessions {
		sessions = append(sessions, s)
	}
	return sessions
}

func (h *protocolListener) startPolling() {
	for _, s := range h.snapshotSessions() {
		if s.conn != nil {
			s.ensurePoll()
		}
	}
}

func (h *protocolListener) stop() {
	h.cancel()
	if h.tcp != nil {
		_ = h.tcp.Close()
	}
	if h.udp != nil {
		_ = h.udp.Close()
	}
	for _, s := range h.snapshotSessions() {
		s.close()
	}
}

func (h *protocolListener) newSession(remote string, conn net.Conn, addr net.Addr) *listenerSession {
	return &listenerSession{host: h, remote: remote, conn: conn, addr: addr, done: make(chan struct{}), lastSeen: time.Now(), pending: make(map[string]chan commandResult)}
}

func (h *protocolListener) accept() {
	for {
		conn, err := h.tcp.Accept()
		if err != nil {
			if h.ctx.Err() == nil {
				h.owner.warn("accept protocol connection", err)
			}
			return
		}
		h.mu.Lock()
		if h.ctx.Err() != nil {
			h.mu.Unlock()
			_ = conn.Close()
			continue
		}
		if len(h.sessions) >= h.owner.sessionLimit() {
			h.mu.Unlock()
			h.owner.refuse(h.snapshot(), conn.RemoteAddr().String())
			_ = conn.Close()
			continue
		}
		s := h.newSession(conn.RemoteAddr().String(), conn, nil)
		h.sessions[s.remote] = s
		h.mu.Unlock()
		go s.receiveTCP()
		if len(h.snapshot().Queries) > 0 {
			s.ensurePoll()
		}
	}
}

func (h *protocolListener) receiveUDP() {
	go h.expireUDPLoop()
	buffer := make([]byte, 65536)
	for {
		n, addr, err := h.udp.ReadFrom(buffer)
		if err != nil {
			if h.ctx.Err() != nil {
				return
			}
			if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
				continue
			}
			h.owner.warn("receive protocol datagram", err)
			return
		}
		if n == 0 {
			continue
		}
		h.mu.Lock()
		s := h.sessions[addr.String()]
		full := false
		if s == nil && len(h.sessions) < h.owner.sessionLimit() {
			s = h.newSession(addr.String(), nil, addr)
			s.packets = make(chan []byte, 16)
			h.sessions[s.remote] = s
			go s.processUDP()
		} else if s == nil {
			full = true
		}
		h.mu.Unlock()
		if full {
			h.owner.refuse(h.snapshot(), addr.String())
		}
		if s != nil {
			select {
			case s.packets <- append([]byte(nil), buffer[:n]...):
			default:
			}
		}
	}
}

func (h *protocolListener) expireUDPLoop() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-h.ctx.Done():
			return
		case <-ticker.C:
			h.expireUDP()
		}
	}
}

func (h *protocolListener) expireUDP() {
	idle := baseIdleTimeout(h.snapshot().IdleTimeoutSec)
	for _, s := range h.snapshotSessions() {
		s.mu.Lock()
		expired := time.Since(s.lastSeen) > idle && len(s.pending) == 0
		s.mu.Unlock()
		if expired {
			s.close()
		}
	}
}

func (r *Listeners) device(ctx context.Context, p model.DeviceAccessProfile, id, name string) (model.ManagedDevice, error) {
	if !model.ValidProtocolDeviceID(id) {
		return model.ManagedDevice{}, errors.New("protocol returned invalid device id")
	}
	if p.DeviceID != "" && p.DeviceID != id {
		return model.ManagedDevice{}, errors.New("protocol device does not match access profile")
	}
	// Profile and product state is checked at most every admissionTTL per
	// listener, not with two queries on every frame.
	profileKey := p.TenantID + "\x00" + p.ID
	productKey := p.TenantID + "\x00" + p.ProductID
	profile, cached := cacheGet(&r.checks.mu, &r.checks.profiles, profileKey)
	if !cached || profile.config != p.Configuration() {
		var current model.DeviceAccessProfile
		var e error
		if p.ID == model.ProductListenerID(p.ProductID) {
			var prod model.Product
			prod, e = r.repo.GetProduct(ctx, p.TenantID, p.ProductID)
			current, _ = prod.ListenerProfile()
			if e == nil {
				cachePut(&r.checks.mu, &r.checks.products, productKey, cachedAdmission{ok: prod.Status == "ENABLED"})
			}
		} else {
			current, e = r.repo.GetDeviceAccessProfile(ctx, p.TenantID, p.ID)
		}
		profile = cachedAdmission{ok: e == nil && current.Enabled, config: current.Configuration()}
		if e == nil {
			cachePut(&r.checks.mu, &r.checks.profiles, profileKey, profile)
		}
	}
	if !profile.ok || profile.config != p.Configuration() {
		return model.ManagedDevice{}, errors.New("protocol access profile is disabled or changed")
	}
	product, cached := cacheGet(&r.checks.mu, &r.checks.products, productKey)
	if !cached {
		current, e := r.repo.GetProduct(ctx, p.TenantID, p.ProductID)
		product = cachedAdmission{ok: e == nil && current.Status == "ENABLED"}
		if e == nil {
			cachePut(&r.checks.mu, &r.checks.products, productKey, product)
		}
	}
	if !product.ok {
		return model.ManagedDevice{}, errors.New("protocol product is disabled or unavailable")
	}
	deviceKey := p.TenantID + "\x00" + id
	if device, cached := cacheGet(&r.checks.mu, &r.checks.devices, deviceKey); cached {
		return checkedProtocolDevice(device, p)
	}
	device, err := r.repo.GetManagedDevice(ctx, p.TenantID, id)
	if err == nil {
		cachePut(&r.checks.mu, &r.checks.devices, deviceKey, device)
		return checkedProtocolDevice(device, p)
	}
	if !p.AutoRegister {
		return device, fmt.Errorf("protocol device is not registered: %w", err)
	}
	// Only automatic registration needs the lock; it rechecks the device so
	// two sessions of a new device register it once.
	r.registerMu.Lock()
	defer r.registerMu.Unlock()
	if device, err = r.repo.GetManagedDevice(ctx, p.TenantID, id); err == nil {
		cachePut(&r.checks.mu, &r.checks.devices, deviceKey, device)
		return checkedProtocolDevice(device, p)
	}
	device, _, err = r.repo.RegisterProtocolDevice(ctx, p, id, name)
	if err == nil {
		cachePut(&r.checks.mu, &r.checks.devices, deviceKey, device)
	}
	return device, err
}

func checkedProtocolDevice(device model.ManagedDevice, p model.DeviceAccessProfile) (model.ManagedDevice, error) {
	if device.GatewayID != "" || device.TenantID != p.TenantID || device.ProductID != p.ProductID || strings.EqualFold(device.Status, "DISABLED") {
		return device, errors.New("protocol device is disabled or belongs to another product")
	}
	return device, nil
}
