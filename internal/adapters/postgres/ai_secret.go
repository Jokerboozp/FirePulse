package postgres

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"strings"
)

const encryptedSecretPrefix = "enc:v1:"

// SetAISecretKey 配置用于加密 ai_model_config 中 AI 模型 API 密钥的平台密钥，
// 采用 AES-256-GCM 加密（带 "enc:v1:" 前缀），同时兼容读取历史明文以支持平滑升级。
func (r *Repository) SetAISecretKey(secret string) {
	secret = strings.TrimSpace(secret)
	if secret == "" {
		r.aiSecretKey = nil
		return
	}
	sum := sha256.Sum256([]byte("torchlink:ai-model-secret:v1:" + secret))
	r.aiSecretKey = sum[:]
}

// EncryptAISecret 使用已配置的密钥加密 AI 或 Embedding API 密钥。
func (r *Repository) EncryptAISecret(plain string) (string, error) {
	if plain == "" || len(r.aiSecretKey) == 0 || strings.HasPrefix(plain, encryptedSecretPrefix) {
		return plain, nil
	}
	block, err := aes.NewCipher(r.aiSecretKey)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	ciphertext := gcm.Seal(nonce, nonce, []byte(plain), nil)
	return encryptedSecretPrefix + base64.StdEncoding.EncodeToString(ciphertext), nil
}

// DecryptAISecret 解密已存储的 AI 或 Embedding API 密钥，并兼容读取历史明文记录。
func (r *Repository) DecryptAISecret(stored string) (string, error) {
	if !strings.HasPrefix(stored, encryptedSecretPrefix) {
		// 向后兼容历史明文记录。
		return stored, nil
	}
	if len(r.aiSecretKey) == 0 {
		return "", errors.New("AI secret key is not configured to decrypt stored API key")
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(stored, encryptedSecretPrefix))
	if err != nil {
		return "", errors.New("stored AI API key ciphertext is malformed")
	}
	block, err := aes.NewCipher(r.aiSecretKey)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	if len(raw) < gcm.NonceSize() {
		return "", errors.New("stored AI API key ciphertext is truncated")
	}
	nonce, ciphertext := raw[:gcm.NonceSize()], raw[gcm.NonceSize():]
	plain, err := gcm.Open(nil, nonce, ciphertext, nil)
	if err != nil {
		return "", errors.New("failed to decrypt stored AI API key")
	}
	return string(plain), nil
}
