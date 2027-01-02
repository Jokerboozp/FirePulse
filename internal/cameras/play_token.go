package cameras

import (
	"crypto/sha256"
	"errors"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	playTokenIssuer = "firepulse-camera-play"
	playTokenTTL    = 60 * time.Second
	recordTokenTTL  = 15 * time.Minute
)

// PlayTokenClaims 将短时效播放令牌绑定到单个用户、租户、摄像头与流标识。
type PlayTokenClaims struct {
	TenantID   string `json:"tid"`
	UserID     string `json:"uid"`
	CameraID   string `json:"cid"`
	App        string `json:"app"`
	Stream     string `json:"str"`
	RecordFile string `json:"rec,omitempty"`
	jwt.RegisteredClaims
}

type playTokenSigner struct {
	key []byte
}

func newPlayTokenSigner(secret string) *playTokenSigner {
	sum := sha256.Sum256([]byte("firepulse/cameras/play-token/v1\x00" + secret))
	return &playTokenSigner{key: sum[:]}
}

func (s *playTokenSigner) Issue(tenantID, userID, cameraID, app, stream string, now time.Time) (string, int64, error) {
	return s.issueWithTTL(tenantID, userID, cameraID, app, stream, "", playTokenTTL, now)
}

func (s *playTokenSigner) IssueRecord(tenantID, userID, cameraID, app, stream, recordFile string, now time.Time) (string, int64, error) {
	return s.issueWithTTL(tenantID, userID, cameraID, app, stream, recordFile, recordTokenTTL, now)
}

func (s *playTokenSigner) issueWithTTL(tenantID, userID, cameraID, app, stream, recordFile string, ttl time.Duration, now time.Time) (string, int64, error) {
	if now.IsZero() {
		now = time.Now()
	}
	exp := now.Add(ttl)
	claims := PlayTokenClaims{
		TenantID:   tenantID,
		UserID:     userID,
		CameraID:   cameraID,
		App:        app,
		Stream:     stream,
		RecordFile: recordFile,
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    playTokenIssuer,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(exp),
		},
	}
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	signed, err := token.SignedString(s.key)
	if err != nil {
		return "", 0, err
	}
	return signed, exp.UnixMilli(), nil
}

func (s *playTokenSigner) Verify(raw string) (PlayTokenClaims, error) {
	var claims PlayTokenClaims
	if raw == "" {
		return claims, errors.New("缺少播放令牌")
	}
	parsed, err := jwt.ParseWithClaims(raw, &claims, func(token *jwt.Token) (any, error) {
		if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, errors.New("无效的令牌签名算法")
		}
		return s.key, nil
	}, jwt.WithIssuer(playTokenIssuer))
	if err != nil || !parsed.Valid {
		return PlayTokenClaims{}, errors.New("播放令牌无效或已过期")
	}
	if claims.TenantID == "" || claims.CameraID == "" || claims.App == "" || claims.Stream == "" {
		return PlayTokenClaims{}, errors.New("播放令牌缺少必要字段")
	}
	return claims, nil
}
