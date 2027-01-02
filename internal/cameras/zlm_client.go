package cameras

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ZLMClient 用于在内网调用可选的 ZLMediaKit HTTP API。
type ZLMClient struct {
	BaseURL    string
	Secret     string
	HTTPClient *http.Client
}

func NewZLMClient(baseURL, secret string) *ZLMClient {
	return &ZLMClient{
		BaseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		Secret:  strings.TrimSpace(secret),
		HTTPClient: &http.Client{
			Timeout: 0, // 单次请求超时统一通过 context 控制
		},
	}
}

func (c *ZLMClient) Configured() bool {
	return c != nil && c.BaseURL != ""
}

type zlmResponse struct {
	Code int             `json:"code"`
	Msg  string          `json:"msg"`
	Port int             `json:"port"`
	Key  string          `json:"key"`
	Data json.RawMessage `json:"data"`
}

func (c *ZLMClient) endpointURL(apiPath string, params url.Values) string {
	if params == nil {
		params = url.Values{}
	}
	if c.Secret != "" {
		params.Set("secret", c.Secret)
	}
	endpoint := c.BaseURL + apiPath
	if encoded := params.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}
	return endpoint
}

func (c *ZLMClient) call(ctx context.Context, apiPath string, params url.Values) (zlmResponse, error) {
	if !c.Configured() {
		return zlmResponse{}, ErrMediaUnavailable
	}
	callCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(callCtx, http.MethodGet, c.endpointURL(apiPath, params), nil)
	if err != nil {
		return zlmResponse{}, err
	}
	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return zlmResponse{}, fmt.Errorf("请求流媒体网关失败: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return zlmResponse{}, err
	}
	if resp.StatusCode >= 400 {
		return zlmResponse{}, fmt.Errorf("流媒体网关返回异常状态 %d", resp.StatusCode)
	}
	var out zlmResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return zlmResponse{}, fmt.Errorf("解析流媒体网关响应失败: %w", err)
	}
	if out.Code != 0 {
		msg := strings.TrimSpace(out.Msg)
		if msg == "" {
			msg = fmt.Sprintf("code=%d", out.Code)
		}
		return out, fmt.Errorf("流媒体网关操作失败: %s", msg)
	}
	return out, nil
}

// SetServerConfig 向 ZLMediaKit 应用运行时配置项（如 rtc.externIP）。
func (c *ZLMClient) SetServerConfig(ctx context.Context, values map[string]string) error {
	if len(values) == 0 {
		return nil
	}
	params := url.Values{}
	for k, v := range values {
		params.Set(k, v)
	}
	_, err := c.call(ctx, "/index/api/setServerConfig", params)
	return err
}

// OpenRtpServer 在 ZLMediaKit 上为单路 GB/T 28181 流分配 RTP 收流端口。
// tcpMode：0=UDP，1=TCP 被动模式，2=TCP 主动模式。
func (c *ZLMClient) OpenRtpServer(ctx context.Context, streamID string, tcpMode int, ssrc uint32) (int, error) {
	params := url.Values{}
	params.Set("port", "0")
	params.Set("tcp_mode", strconv.Itoa(tcpMode))
	params.Set("stream_id", streamID)
	if ssrc > 0 {
		params.Set("ssrc", strconv.FormatUint(uint64(ssrc), 10))
	}
	res, err := c.call(ctx, "/index/api/openRtpServer", params)
	if err != nil {
		return 0, err
	}
	if res.Port <= 0 {
		return 0, fmt.Errorf("流媒体网关未分配有效 RTP 端口")
	}
	return res.Port, nil
}

// CloseRtpServer 关闭已分配的 GB/T 28181 RTP 收流服务。
func (c *ZLMClient) CloseRtpServer(ctx context.Context, streamID string) error {
	params := url.Values{}
	params.Set("stream_id", streamID)
	_, err := c.call(ctx, "/index/api/closeRtpServer", params)
	return err
}

// AddStreamProxy 为 RTSP/RTMP/HLS/FLV 摄像头启动按需拉流代理。
func (c *ZLMClient) AddStreamProxy(ctx context.Context, app, stream, targetURL string) (string, error) {
	params := url.Values{}
	params.Set("vhost", "__defaultVhost__")
	params.Set("app", app)
	params.Set("stream", stream)
	params.Set("url", targetURL)
	params.Set("rtp_type", "0") // 局域网 RTSP 优先走 TCP 以提高稳定性
	params.Set("enable_hls", "0")
	params.Set("enable_mp4", "0")
	params.Set("enable_rtmp", "1")
	params.Set("enable_rtsp", "1")
	params.Set("enable_fmp4", "1")
	// 由无观看者回调结合 activeClips 决定是否关闭拉流代理。
	params.Set("auto_close", "0")
	params.Set("mp4_as_player", "1")
	res, err := c.call(ctx, "/index/api/addStreamProxy", params)
	if err != nil {
		return "", err
	}
	var data struct {
		Key string `json:"key"`
	}
	if len(res.Data) > 0 {
		_ = json.Unmarshal(res.Data, &data)
	}
	if data.Key != "" {
		return data.Key, nil
	}
	return res.Key, nil
}

// DelStreamProxy 按代理 key 停止拉流代理。
func (c *ZLMClient) DelStreamProxy(ctx context.Context, key string) error {
	if key == "" {
		return nil
	}
	params := url.Values{}
	params.Set("key", key)
	_, err := c.call(ctx, "/index/api/delStreamProxy", params)
	return err
}

// StreamAlive 检查指定 app/stream 在 ZLMediaKit 中是否已有活跃媒体轨道。
func (c *ZLMClient) StreamAlive(ctx context.Context, app, stream string) (bool, error) {
	params := url.Values{}
	params.Set("vhost", "__defaultVhost__")
	params.Set("app", app)
	params.Set("stream", stream)
	res, err := c.call(ctx, "/index/api/getMediaList", params)
	if err != nil {
		return false, err
	}
	var items []json.RawMessage
	if len(res.Data) == 0 {
		return false, nil
	}
	if err := json.Unmarshal(res.Data, &items); err != nil {
		return false, nil
	}
	return len(items) > 0, nil
}

// WebRTCPlay 将浏览器 WebRTC SDP offer 代理给 ZLMediaKit 并返回原始 JSON 应答。
func (c *ZLMClient) WebRTCPlay(ctx context.Context, app, stream string, offerSDP []byte) ([]byte, int, error) {
	if !c.Configured() {
		return nil, http.StatusServiceUnavailable, ErrMediaUnavailable
	}
	params := url.Values{}
	params.Set("app", app)
	params.Set("stream", stream)
	params.Set("type", "play")
	rtcCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(rtcCtx, http.MethodPost, c.endpointURL("/index/api/webrtc", params), bytes.NewReader(offerSDP))
	if err != nil {
		return nil, http.StatusInternalServerError, err
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return nil, http.StatusBadGateway, fmt.Errorf("WebRTC 信令转发失败: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, http.StatusBadGateway, err
	}
	return body, resp.StatusCode, nil
}

// GetSnap 向 ZLMediaKit 请求指定流地址（本地 RTSP 回环或源地址）的 JPEG 抓拍帧。
func (c *ZLMClient) GetSnap(ctx context.Context, targetURL string, timeoutSec int) ([]byte, error) {
	if !c.Configured() {
		return nil, ErrMediaUnavailable
	}
	if timeoutSec <= 0 {
		timeoutSec = 10
	}
	params := url.Values{}
	params.Set("url", targetURL)
	params.Set("timeout_sec", strconv.Itoa(timeoutSec))
	params.Set("expire_sec", "1")
	snapCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutSec+5)*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(snapCtx, http.MethodGet, c.endpointURL("/index/api/getSnap", params), nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("抓拍请求失败: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 10<<20))
	if err != nil {
		return nil, err
	}
	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if resp.StatusCode >= 400 || (!strings.Contains(ct, "image/") && !bytes.HasPrefix(body, []byte{0xFF, 0xD8, 0xFF})) {
		return nil, fmt.Errorf("抓拍失败，流可能尚未就绪（status=%d）", resp.StatusCode)
	}
	return body, nil
}

// InternalStreamRTSPURL 构造 ZLMediaKit 内部回环 RTSP 地址，供活跃流调用 getSnap 使用。
func (c *ZLMClient) InternalStreamRTSPURL(app, stream string) string {
	return fmt.Sprintf("rtsp://127.0.0.1:554/%s/%s", url.PathEscape(app), url.PathEscape(stream))
}

// StartRecord 在 ZLMediaKit 上启动 MP4 短片录制（type=1）。
func (c *ZLMClient) StartRecord(ctx context.Context, app, stream string, maxSecond int) error {
	if maxSecond <= 0 {
		maxSecond = 30
	}
	params := url.Values{}
	params.Set("type", "1")
	params.Set("vhost", "__defaultVhost__")
	params.Set("app", app)
	params.Set("stream", stream)
	params.Set("max_second", strconv.Itoa(maxSecond))
	_, err := c.call(ctx, "/index/api/startRecord", params)
	return err
}

// StopRecord 停止 ZLMediaKit 上的 MP4 录制（type=1）。
func (c *ZLMClient) StopRecord(ctx context.Context, app, stream string) error {
	params := url.Values{}
	params.Set("type", "1")
	params.Set("vhost", "__defaultVhost__")
	params.Set("app", app)
	params.Set("stream", stream)
	_, err := c.call(ctx, "/index/api/stopRecord", params)
	return err
}

// GetMP4RecordFiles 返回 ZLMediaKit 在指定日期（YYYY-MM-DD）下录制的 MP4 文件路径列表。
func (c *ZLMClient) GetMP4RecordFiles(ctx context.Context, app, stream, period string) ([]string, error) {
	params := url.Values{}
	params.Set("vhost", "__defaultVhost__")
	params.Set("app", app)
	params.Set("stream", stream)
	if period != "" {
		params.Set("period", period)
	}
	res, err := c.call(ctx, "/index/api/getMP4RecordFile", params)
	if err != nil {
		return nil, err
	}
	var data struct {
		Paths []string `json:"paths"`
	}
	if len(res.Data) > 0 {
		if err := json.Unmarshal(res.Data, &data); err != nil {
			return nil, fmt.Errorf("解析录像列表失败: %w", err)
		}
	}
	return data.Paths, nil
}

// DownloadMP4Record 从 ZLMediaKit 的 HTTP rootPath/record 下载已录制的 MP4 文件。
func (c *ZLMClient) DownloadMP4Record(ctx context.Context, app, stream, period, filename string, maxBytes int64) ([]byte, error) {
	if !c.Configured() {
		return nil, ErrMediaUnavailable
	}
	if maxBytes <= 0 {
		maxBytes = 20 << 20
	}
	dlCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	target := fmt.Sprintf("%s/record/%s/%s/%s/%s",
		c.BaseURL,
		url.PathEscape(app),
		url.PathEscape(stream),
		url.PathEscape(period),
		url.PathEscape(filename),
	)
	req, err := http.NewRequestWithContext(dlCtx, http.MethodGet, target, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("download mp4 record: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("download mp4 record http %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("recorded mp4 exceeds %d bytes", maxBytes)
	}
	return data, nil
}

// OpenMP4RecordStream 向 ZLMediaKit 发起支持 HTTP Range 的本地录像文件读取请求，调用方负责关闭响应体。
func (c *ZLMClient) OpenMP4RecordStream(ctx context.Context, client *http.Client, app, stream, period, filename, rangeHeader, ifRangeHeader string) (*http.Response, error) {
	if !c.Configured() {
		return nil, ErrMediaUnavailable
	}
	target := fmt.Sprintf("%s/record/%s/%s/%s/%s",
		c.BaseURL,
		url.PathEscape(app),
		url.PathEscape(stream),
		url.PathEscape(period),
		url.PathEscape(filename),
	)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, err
	}
	if rangeHeader != "" {
		req.Header.Set("Range", rangeHeader)
	}
	if ifRangeHeader != "" {
		req.Header.Set("If-Range", ifRangeHeader)
	}
	hc := client
	if hc == nil {
		hc = c.HTTPClient
	}
	return hc.Do(req)
}

// InternalFLVURL 构造 ZLMediaKit 内部 HTTP-FLV 地址供流代理使用。
func (c *ZLMClient) InternalFLVURL(app, stream string) string {
	return fmt.Sprintf("%s/%s/%s.live.flv", c.BaseURL, url.PathEscape(app), url.PathEscape(stream))
}

// InternalWSFLVURL 构造 ZLMediaKit 内部 WS-FLV 地址供 WebSocket 代理使用。
func (c *ZLMClient) InternalWSFLVURL(app, stream string) string {
	base := c.BaseURL
	switch {
	case strings.HasPrefix(base, "https://"):
		base = "wss://" + strings.TrimPrefix(base, "https://")
	case strings.HasPrefix(base, "http://"):
		base = "ws://" + strings.TrimPrefix(base, "http://")
	}
	return fmt.Sprintf("%s/%s/%s.live.flv", base, url.PathEscape(app), url.PathEscape(stream))
}
