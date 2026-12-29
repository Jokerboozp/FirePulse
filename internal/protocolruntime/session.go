package protocolruntime

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"iot-platform/internal/model"
	"iot-platform/internal/protocolworker"
)

func (s *listenerSession) close() {
	s.once.Do(func() {
		close(s.done)
		if s.conn != nil {
			_ = s.conn.Close()
		}
		s.mu.Lock()
		s.closed = true
		deviceID := s.deviceID
		for id, ch := range s.pending {
			ch <- commandResult{err: errors.New("device session closed")}
			delete(s.pending, id)
		}
		s.mu.Unlock()
		s.host.mu.Lock()
		if s.host.identified[deviceID] == s {
			delete(s.host.identified, deviceID)
		}
		if s.host.sessions[s.remote] == s {
			delete(s.host.sessions, s.remote)
		}
		s.host.mu.Unlock()
		if deviceID != "" {
			s.host.owner.reportConnection(s.host.snapshot(), deviceID, false)
		}
	})
}

func (s *listenerSession) receiveTCP() {
	defer s.close()
	buffer := make([]byte, 0, 16384)
	chunk := make([]byte, 16384)
	for {
		idle := s.host.tcpIdleTimeout()
		s.mu.Lock()
		deadline := time.Now().Add(idle)
		if s.partial {
			deadline = s.frameStarted.Add(listenerFrameTimeout)
		}
		s.mu.Unlock()
		_ = s.conn.SetReadDeadline(deadline)
		n, err := s.conn.Read(chunk[:min(len(chunk), listenerMaxBuffer-len(buffer))])
		if n > 0 {
			buffer = append(buffer, chunk[:n]...)
			for len(buffer) > 0 {
				consumed, needMore, frameErr := s.frame(buffer, false)
				var transient transientFrameError
				if errors.As(frameErr, &transient) {
					// Keep the connection: closing every session during
					// backpressure would turn into a reconnect storm.
					s.host.owner.dropped.Add(1)
					s.host.owner.warn("protocol TCP frame dropped, device will retransmit", frameErr)
					buffer = consumeFrameBuffer(buffer, consumed)
					continue
				}
				if frameErr != nil {
					s.host.mu.Lock()
					s.host.lastError = limitError(frameErr.Error(), 512)
					s.host.mu.Unlock()
					s.host.owner.warn("protocol TCP frame rejected", frameErr)
					return
				}
				if needMore {
					break
				}
				buffer = consumeFrameBuffer(buffer, consumed)
			}
		}
		if err != nil {
			return
		}
	}
}

func consumeFrameBuffer(buf []byte, consumed int) []byte {
	if consumed <= 0 {
		return buf
	}
	if consumed >= len(buf) {
		return buf[:0]
	}
	n := copy(buf, buf[consumed:])
	return buf[:n]
}

func (s *listenerSession) processUDP() {
	defer s.close()
	for {
		select {
		case <-s.done:
			return
		case <-s.host.ctx.Done():
			return
		case packet := <-s.packets:
			if _, _, err := s.frame(packet, true); err != nil {
				var transient transientFrameError
				if errors.As(err, &transient) {
					s.host.owner.dropped.Add(1)
				}
				s.host.owner.warn("protocol UDP frame rejected", err)
			}
		}
	}
}

// prepareRelease selects the release under the session I/O lock without
// holding s.mu across repository/coordinator lookups.
func (s *listenerSession) prepareRelease(ctx context.Context, p model.DeviceAccessProfile) (model.ProtocolRelease, json.RawMessage, error) {
	s.mu.Lock()
	if s.closed || s.host.ctx.Err() != nil {
		s.mu.Unlock()
		return model.ProtocolRelease{}, nil, errors.New("listener stopped")
	}
	if s.release.Version != "" && (s.partial || len(s.pending) > 0) {
		rel, st := s.release, append(json.RawMessage(nil), s.state...)
		s.mu.Unlock()
		return rel, st, nil
	}
	s.mu.Unlock()
	release, err := s.host.owner.release(ctx, p)
	if err != nil {
		return model.ProtocolRelease{}, nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.host.ctx.Err() != nil {
		return model.ProtocolRelease{}, nil, errors.New("listener stopped")
	}
	if s.release.Version != "" && (s.partial || len(s.pending) > 0) {
		return s.release, append(json.RawMessage(nil), s.state...), nil
	}
	if s.release.ProtocolID != release.ProtocolID || s.release.Version != release.Version {
		s.state = nil
	}
	s.release = release
	return s.release, append(json.RawMessage(nil), s.state...), nil
}

func profileTimeout(p model.DeviceAccessProfile) time.Duration {
	timeout := time.Duration(p.TimeoutMs) * time.Millisecond
	if timeout <= 0 {
		return 5 * time.Second
	}
	return min(timeout, 30*time.Second)
}

func (s *listenerSession) invokeWith(ctx context.Context, p model.DeviceAccessProfile, release model.ProtocolRelease, state json.RawMessage, deviceID string, request protocolworker.Request) (protocolworker.Response, error) {
	r := s.host.owner
	timeout := profileTimeout(p)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	select {
	case r.workers <- struct{}{}:
	case <-ctx.Done():
		return protocolworker.Response{}, ctx.Err()
	}
	defer func() { <-r.workers }()
	request.Version = 2
	if request.DeviceID == "" {
		request.DeviceID = deviceID
	}
	if request.DeviceID == "" {
		request.DeviceID = p.DeviceID
	}
	request.State = append(json.RawMessage(nil), state...)
	if request.Now == 0 {
		request.Now = time.Now().UnixMilli()
	}
	response, err := r.call(ctx, r.root, release, request)
	if err != nil {
		return response, err
	}
	if response.Error != "" {
		return response, errors.New(response.Error)
	}
	if len(response.State) > listenerMaxState || (len(response.State) > 0 && !json.Valid(response.State)) {
		return response, errors.New("protocol state is invalid or too large")
	}
	if len(response.Reply) > listenerMaxBuffer*2 {
		return response, errors.New("protocol reply is too large")
	}
	return response, nil
}

func (s *listenerSession) frame(data []byte, datagram bool) (int, bool, error) {
	s.ioMu.Lock()
	defer s.ioMu.Unlock()
	s.mu.Lock()
	if s.closed || s.host.ctx.Err() != nil {
		s.mu.Unlock()
		return 0, false, errors.New("listener stopped")
	}
	sessionDeviceID := s.deviceID
	s.mu.Unlock()

	p := s.host.snapshot()
	limit := listenerMaxBuffer
	if p.FrameMaxBytes > 0 {
		limit = min(limit, p.FrameMaxBytes)
	}
	if len(data) > limit {
		if datagram {
			return 0, false, errors.New("protocol datagram exceeds configured frame limit")
		}
		// A TCP read may contain the start of the next frame.
		data = data[:limit]
	}
	if sessionDeviceID != "" {
		s.host.mu.Lock()
		current := s.host.identified[sessionDeviceID]
		s.host.mu.Unlock()
		if current != s {
			return 0, false, errors.New("device reconnected on another session")
		}
	}
	release, stateSnapshot, err := s.prepareRelease(s.host.ctx, p)
	if err != nil {
		return 0, false, err
	}
	receivedAt := time.Now().UnixMilli()
	response, err := s.invokeWith(s.host.ctx, p, release, stateSnapshot, sessionDeviceID, protocolworker.Request{Operation: "ingress", Data: hex.EncodeToString(data), Now: receivedAt})
	if err != nil {
		return 0, false, err
	}
	if response.NeedMore {
		if datagram || response.Consumed != 0 || len(data) >= limit {
			return 0, false, errors.New("invalid incomplete protocol frame")
		}
		s.mu.Lock()
		if !s.partial {
			s.frameStarted = time.Now()
		}
		s.partial = true
		s.mu.Unlock()
		return 0, true, nil
	}
	if response.Consumed <= 0 || response.Consumed > len(data) || (datagram && response.Consumed != len(data)) {
		return 0, false, errors.New("invalid protocol consumed length")
	}
	reply, err := hex.DecodeString(response.Reply)
	if err != nil {
		return 0, false, errors.New("invalid protocol reply hex")
	}
	if response.Skip {
		now := time.Now()
		skipDeviceID := strings.TrimSpace(response.DeviceID)
		if skipDeviceID != "" {
			if sessionDeviceID != "" && skipDeviceID != sessionDeviceID {
				return 0, false, errors.New("protocol session device identity changed")
			}
			device, err := s.host.owner.device(s.host.ctx, p, skipDeviceID, response.DeviceName)
			if err != nil {
				return 0, false, err
			}
			if err := s.commitIdentified(p, device, response.State, now); err != nil {
				return 0, false, err
			}
		} else {
			s.mu.Lock()
			s.partial = false
			s.lastSeen = now
			s.state = append(json.RawMessage(nil), response.State...)
			s.mu.Unlock()
		}
		if err := s.replyAndAck(release, response, reply, ""); err != nil {
			return 0, false, err
		}
		return response.Consumed, false, nil
	}
	deviceID := strings.TrimSpace(response.DeviceID)
	if deviceID == "" {
		deviceID = sessionDeviceID
	}
	if deviceID == "" {
		deviceID = p.DeviceID
	}
	if deviceID == "" && !datagram && len(reply) == 0 && len(response.Children) == 0 && response.CorrelationID == "" {
		s.mu.Lock()
		s.partial = false
		s.state = append(json.RawMessage(nil), response.State...)
		s.mu.Unlock()
		return response.Consumed, false, nil
	}
	if sessionDeviceID != "" && deviceID != sessionDeviceID {
		return 0, false, errors.New("protocol session device identity changed")
	}
	if len(response.Children) > 0 && sessionDeviceID == "" {
		return 0, false, errors.New("主设备注册完成后才能上报子设备")
	}
	device, err := s.host.owner.device(s.host.ctx, p, deviceID, response.DeviceName)
	if err != nil {
		return 0, false, err
	}
	payload, _ := json.Marshal(strings.ToUpper(hex.EncodeToString(data[:response.Consumed])))
	raw := model.RawMessage{Source: "go-protocol-" + p.Network + "-listener", TenantID: p.TenantID, ProductID: p.ProductID, DeviceID: device.ID, DeviceName: device.Name, Protocol: release.ProtocolID, Transport: strings.ToUpper(p.Network), PayloadFormat: "hex", Payload: payload, RemoteAddress: s.remote, ProtocolID: release.ProtocolID, ProtocolVersion: release.Version, PointTableVersion: release.PointTableVersion, CollectorID: p.CollectorID, Metadata: map[string]any{"profileId": p.ID, "profileFingerprint": p.ConfigurationFingerprint()}}
	// Decode runs in a fresh process, possibly asynchronously or during replay.
	// Preserve the state from before this frame instead of consulting a live session.
	if len(stateSnapshot) > 0 {
		raw.Metadata["protocolState"] = append(json.RawMessage(nil), stateSnapshot...)
	}
	if len(response.Children) > 0 {
		raw.Metadata["children"] = response.Children
	}
	raw.ReceivedAt = receivedAt
	raw.Normalize(time.Now())
	if err := s.host.owner.ingest(s.host.ctx, raw); err != nil {
		if !errors.Is(err, model.ErrPermanent) && s.host.ctx.Err() == nil {
			s.mu.Lock()
			s.partial = false
			s.mu.Unlock()
			return response.Consumed, false, transientFrameError{fmt.Errorf("ingest protocol frame: %w", err)}
		}
		return 0, false, fmt.Errorf("ingest protocol frame: %w", err)
	}
	if err := s.ingestChildren(p, device, raw, response.Children); err != nil {
		return 0, false, err
	}
	if err := s.commitIdentified(p, device, response.State, time.Now()); err != nil {
		return 0, false, err
	}
	if err := s.replyAndAck(release, response, reply, raw.MessageID); err != nil {
		return 0, false, err
	}
	return response.Consumed, false, nil
}

func (s *listenerSession) commitIdentified(p model.DeviceAccessProfile, device model.ManagedDevice, state json.RawMessage, now time.Time) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errors.New("listener stopped")
	}
	wasUnidentified := s.deviceID == ""
	s.partial = false
	s.deviceID = device.ID
	s.lastSeen = now
	s.state = append(json.RawMessage(nil), state...)
	s.mu.Unlock()
	if wasUnidentified {
		s.host.owner.reportConnection(p, device.ID, true)
	}
	s.host.mu.Lock()
	previous := s.host.identified[device.ID]
	s.host.identified[device.ID] = s
	s.host.lastError = ""
	s.host.lastAcceptedAt = max(s.host.lastAcceptedAt, now.UnixMilli())
	s.host.mu.Unlock()
	if previous != nil && previous != s {
		go previous.close()
	}
	return nil
}

func (s *listenerSession) replyAndAck(release model.ProtocolRelease, response protocolworker.Response, reply []byte, rawMessageID string) error {
	if len(reply) > 0 {
		if err := s.write(reply); err != nil {
			return err
		}
	}
	if response.CorrelationID == "" {
		return nil
	}
	s.mu.Lock()
	ch := s.pending[response.CorrelationID]
	cmdChild := s.commandChild
	matched := true
	if ch != nil && cmdChild != nil {
		matched = false
		for _, c := range response.Children {
			if c.Address == cmdChild.ChildAddress && c.Type == cmdChild.ChildType {
				matched = true
				break
			}
		}
	}
	if ch != nil && matched {
		delete(s.pending, response.CorrelationID)
	}
	s.mu.Unlock()
	if ch != nil && matched {
		ack := map[string]any{"status": "acknowledged", "correlationId": response.CorrelationID, "protocolId": release.ProtocolID, "protocolVersion": release.Version}
		if rawMessageID != "" {
			ack["rawMessageId"] = rawMessageID
		}
		ch <- commandResult{value: ack}
	}
	return nil
}

// write is serialized by the session lock with ingress and command encoding.
func (s *listenerSession) write(data []byte) error {
	if s.conn != nil {
		_ = s.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		for len(data) > 0 {
			n, err := s.conn.Write(data)
			if err != nil {
				return err
			}
			if n == 0 {
				return io.ErrShortWrite
			}
			data = data[n:]
		}
		return nil
	}
	_ = s.host.udp.SetWriteDeadline(time.Now().Add(5 * time.Second))
	n, err := s.host.udp.WriteTo(data, s.addr)
	if err == nil && n != len(data) {
		return io.ErrShortWrite
	}
	return err
}

// ErrListenerNotLocal means this process does not run the access profile's
// listener, so it holds none of its device sessions.
var ErrListenerNotLocal = errors.New("protocol listener is not running")

// Command dispatches through the package that owns the online session. A
// nonempty correlationId waits for matching, successfully ingested ingress;
// packages without correlation support return an explicit sent status.
func (r *Listeners) Command(ctx context.Context, tenant, profileID, deviceID string, command map[string]any) (map[string]any, error) {
	r.mu.Lock()
	h := r.hosts[listenerKey(tenant, profileID)]
	r.mu.Unlock()
	if h == nil {
		return nil, ErrListenerNotLocal
	}
	requestedDevice := deviceID
	var child *model.ManagedDevice
	if d, e := r.repo.GetManagedDevice(ctx, tenant, deviceID); e == nil && d.GatewayID != "" {
		child = &d
		deviceID = d.GatewayID
	}
	h.mu.Lock()
	sessions := make([]*listenerSession, 0, len(h.sessions))
	if active := h.identified[deviceID]; active != nil {
		sessions = append(sessions, active)
	} else {
		for _, s := range h.sessions {
			sessions = append(sessions, s)
		}
	}
	h.mu.Unlock()
	for _, s := range sessions {
		matched, result, err := r.sendSessionCommand(ctx, s, deviceID, requestedDevice, child, command)
		if !matched {
			continue
		}
		return result, err
	}
	return nil, errors.New("device has no online protocol session")
}

func (r *Listeners) sendSessionCommand(ctx context.Context, s *listenerSession, deviceID, requestedDevice string, child *model.ManagedDevice, command map[string]any) (bool, map[string]any, error) {
	s.ioMu.Lock()
	ioLocked := true
	defer func() {
		if ioLocked {
			s.ioMu.Unlock()
		}
	}()
	p := s.host.snapshot()
	var sessionDeviceID string
	matched, err := func() (bool, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.closed || (s.deviceID != deviceID && !(s.deviceID == "" && p.ConnectionMode == "dial" && p.DeviceID == deviceID)) || deviceID == "" {
			return false, nil
		}
		if s.partial {
			return true, errors.New("device is receiving an incomplete frame; retry command")
		}
		if s.commandBusy || len(s.pending) > 0 {
			return true, errors.New("device query is in progress; wait for its response")
		}
		sessionDeviceID = s.deviceID
		s.commandBusy = true
		return true, nil
	}()
	if !matched {
		return false, nil, nil
	}
	if err != nil {
		return true, nil, err
	}
	// s.mu is unlocked before registering clearBusy, so a panic inside
	// encodeCommand or write never self-deadlocks on s.mu.
	defer func() {
		s.mu.Lock()
		s.commandBusy = false
		s.commandChild = nil
		s.childRelease = model.ProtocolRelease{}
		s.mu.Unlock()
	}()
	if _, err := r.device(ctx, p, deviceID, ""); err != nil {
		return true, nil, err
	}
	release, stateSnapshot, err := s.prepareRelease(ctx, p)
	if err != nil {
		return true, nil, err
	}
	response, childRelease, err := s.encodeCommand(ctx, p, release, stateSnapshot, sessionDeviceID, child, command)
	if err != nil {
		return true, nil, err
	}
	wire, err := hex.DecodeString(response.Reply)
	if err != nil || len(wire) == 0 || (s.conn == nil && len(wire) > 65507) {
		return true, nil, errors.New("protocol command bytes are empty or invalid")
	}
	id := response.CorrelationID
	if command["_scheduled"] == true && id == "" {
		return true, nil, errors.New("scheduled query requires response correlation")
	}
	if len(id) > 256 {
		return true, nil, errors.New("protocol command correlation id is too long")
	}
	ch := make(chan commandResult, 1)
	if err := func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.closed {
			return errors.New("device session closed")
		}
		if _, exists := s.pending[id]; id != "" && exists {
			return errors.New("duplicate protocol command correlation id")
		}
		if id != "" {
			s.pending[id] = ch
		}
		if child != nil {
			s.commandChild = child
			s.childRelease = childRelease
		}
		return nil
	}(); err != nil {
		return true, nil, err
	}
	if err := s.write(wire); err != nil {
		if id != "" {
			s.mu.Lock()
			if s.pending[id] == ch {
				delete(s.pending, id)
			}
			s.mu.Unlock()
		}
		s.close()
		return true, nil, err
	}
	s.mu.Lock()
	s.state = append(json.RawMessage(nil), response.State...)
	version, protocolID := s.release.Version, s.release.ProtocolID
	s.mu.Unlock()
	if id == "" {
		return true, map[string]any{"status": "sent", "protocolId": protocolID, "protocolVersion": version, "deviceId": requestedDevice}, nil
	}
	ioLocked = false
	s.ioMu.Unlock()
	waitCtx, cancel := context.WithTimeout(ctx, profileTimeout(p))
	defer cancel()
	defer func() {
		s.mu.Lock()
		if s.pending[id] == ch {
			delete(s.pending, id)
		}
		s.mu.Unlock()
	}()
	select {
	case result := <-ch:
		return true, result.value, result.err
	case <-waitCtx.Done():
		s.close() // Late responses must never satisfy a later query on this connection.
		return true, nil, fmt.Errorf("wait protocol command reply: %w", waitCtx.Err())
	}
}
