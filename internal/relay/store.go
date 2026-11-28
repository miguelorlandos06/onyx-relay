package relay

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

// Errores tipados para que el worker pueda reaccionar de forma distinta
// a "ausente" (normal en polling) frente a "rate limit" o "forbidden".
var (
	ErrAbsent      = errors.New("objeto ausente")
	ErrForbidden   = errors.New("acceso denegado")
	ErrRateLimited = errors.New("rate limit")
)

type StoreStatus int

const (
	StatusFound StoreStatus = iota
	StatusAbsent
	StatusForbidden
	StatusRateLimited
	StatusNetworkError
)

func (s StoreStatus) String() string {
	switch s {
	case StatusFound:
		return "found"
	case StatusAbsent:
		return "absent"
	case StatusForbidden:
		return "forbidden"
	case StatusRateLimited:
		return "rate_limited"
	case StatusNetworkError:
		return "network_error"
	}
	return "unknown"
}

type TodusStore struct {
	settings *Settings
	client   *http.Client
	aesKey   []byte

	// Métricas atómicas para el heartbeat.
	Gets     atomic.Int64
	Puts     atomic.Int64
	Deletes  atomic.Int64
	GetErrs  atomic.Int64
	PutErrs  atomic.Int64
	RateHits atomic.Int64
}

// NewTodusStore construye el cliente del bucket.
//
// PERFIL ONYX: el bucket no tiene límites, así que el transporte sube los
// topes de concurrencia (256 conexiones por host) y reutiliza conexiones
// keep-alive agresivamente: el coste de un GET en un runner de GitHub es
// dominado por el RTT, no por el TLS handshake.
func NewTodusStore(settings *Settings) *TodusStore {
	tr := &http.Transport{
		MaxIdleConns:        512,
		MaxIdleConnsPerHost: 256,
		MaxConnsPerHost:     256,
		IdleConnTimeout:     120 * time.Second,
		DisableCompression:  true,
		ForceAttemptHTTP2:   true,
		TLSClientConfig:     &tls.Config{InsecureSkipVerify: !settings.VerifyTLS},
	}
	var aesKey []byte
	if settings.EncryptionEnabled {
		aesKey = deriveAESKey(settings.SharedSecret)
	}
	return &TodusStore{
		settings: settings,
		client:   &http.Client{Transport: tr, Timeout: settings.HTTPTimeout},
		aesKey:   aesKey,
	}
}

func (s *TodusStore) buildURL(key string) string {
	parts := strings.Split(key, "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return fmt.Sprintf("%s/%s", s.settings.BaseURL, strings.Join(parts, "/"))
}

// seal envuelve data en un sobre autenticado.
//   - Si EncryptionEnabled=true: TDS3 (magic + HMAC + nonce + ciphertext AES-GCM)
//   - Si no: TDS2 legacy (magic + HMAC + plaintext)
//
// El HMAC cubre key || 0x00 || blob para vincular el objeto a su llave
// y prevenir ataques de relocalización de objetos entre llaves.
func (s *TodusStore) seal(key string, data []byte) []byte {
	var blob []byte
	magic := EnvelopeMagicLegacy
	if s.settings.EncryptionEnabled && s.aesKey != nil {
		enc, err := encryptAESGCM(s.aesKey, data)
		if err != nil {
			slog.Error("encrypt falló, degradando a legacy", "err", err)
			blob = data
		} else {
			blob = enc
			magic = EnvelopeMagicSecure
		}
	} else {
		blob = data
	}

	h := hmac.New(sha256.New, s.settings.SharedSecret)
	h.Write([]byte(key))
	h.Write([]byte{0})
	h.Write(blob)
	tag := h.Sum(nil)

	out := make([]byte, 4+TagSize+len(blob))
	copy(out[0:4], magic)
	copy(out[4:4+TagSize], tag)
	copy(out[4+TagSize:], blob)
	return out
}

// open verifica y devuelve data. Soporta TDS2 (legacy) y TDS3 (cifrado).
// Devuelve nil si el sobre es inválido (HMAC incorrecto, magic desconocido,
// o decrypt falló).
func (s *TodusStore) open(key string, envelope []byte) []byte {
	if len(envelope) < 4+TagSize {
		return nil
	}
	magic := envelope[:4]
	isLegacy := bytes.Equal(magic, EnvelopeMagicLegacy)
	isSecure := bytes.Equal(magic, EnvelopeMagicSecure)
	if !isLegacy && !isSecure {
		return nil
	}
	tag := envelope[4 : 4+TagSize]
	blob := envelope[4+TagSize:]

	h := hmac.New(sha256.New, s.settings.SharedSecret)
	h.Write([]byte(key))
	h.Write([]byte{0})
	h.Write(blob)
	if !hmac.Equal(tag, h.Sum(nil)) {
		slog.Warn("HMAC inválido en objeto", "key", key)
		return nil
	}

	if isSecure {
		if s.aesKey == nil {
			slog.Warn("objeto TDS3 recibido pero cifrado deshabilitado", "key", key)
			return nil
		}
		plain, err := decryptAESGCM(s.aesKey, blob)
		if err != nil {
			slog.Warn("decrypt falló", "key", key, "err", err)
			return nil
		}
		return plain
	}
	// TDS2 legacy: blob es plaintext ya autenticado
	return blob
}

// newRequest crea una petición con UA y Host opcionales (camuflaje
// domain-fronting del lado cliente; el relay lo replica si se configura).
func (s *TodusStore) newRequest(method, targetURL string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequest(method, targetURL, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", s.settings.UserAgent)
	if s.settings.HostHeader != "" {
		req.Host = s.settings.HostHeader
	}
	return req, nil
}

// Get mantiene la firma original ([]byte) para los bucles de polling
// existentes: devuelve nil para ausente/forbidden/ratelimited, con
// log interno para los casos no-absentes.
func (s *TodusStore) Get(key string, retries int) []byte {
	data, status := s.GetWithStatus(key, retries)
	if status == StatusForbidden || status == StatusNetworkError {
		slog.Debug("get no encontrado", "key", key, "status", status.String())
	}
	return data
}

// GetWithStatus retorna data y un status tipado, para que el worker
// pueda backoffear selectivamente ante rate limit.
func (s *TodusStore) GetWithStatus(key string, retries int) ([]byte, StoreStatus) {
	targetURL := s.buildURL(key)
	var lastStatus StoreStatus
	for attempt := 0; attempt <= retries; attempt++ {
		s.Gets.Add(1)
		req, err := s.newRequest(http.MethodGet, targetURL, nil)
		if err != nil {
			lastStatus = StatusNetworkError
			continue
		}
		resp, err := s.client.Do(req)
		if err != nil {
			lastStatus = StatusNetworkError
			s.GetErrs.Add(1)
			backoff := time.Duration(50*(attempt+1)) * time.Millisecond
			slog.Debug("get error red", "key", key, "err", err, "backoff", backoff)
			time.Sleep(backoff)
			continue
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		switch {
		case resp.StatusCode == http.StatusOK:
			return s.open(key, body), StatusFound
		case resp.StatusCode == http.StatusNotFound:
			return nil, StatusAbsent
		case resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusUnauthorized:
			s.GetErrs.Add(1)
			slog.Warn("get auth error", "key", key, "status", resp.StatusCode)
			return nil, StatusForbidden
		case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
			s.RateHits.Add(1)
			lastStatus = StatusRateLimited
			backoff := time.Duration(200*(attempt+1)) * time.Millisecond
			slog.Warn("get rate limit / 5xx", "key", key, "status", resp.StatusCode, "backoff", backoff)
			time.Sleep(backoff)
			continue
		default:
			lastStatus = StatusNetworkError
			slog.Warn("get status inesperado", "key", key, "status", resp.StatusCode)
		}
	}
	return nil, lastStatus
}

func (s *TodusStore) Put(key string, data []byte) bool {
	targetURL := s.buildURL(key)
	sealed := s.seal(key, data)
	for attempt := 0; attempt <= s.settings.HTTPRetries; attempt++ {
		s.Puts.Add(1)
		req, err := s.newRequest(http.MethodPut, targetURL, bytes.NewReader(sealed))
		if err != nil {
			continue
		}
		resp, err := s.client.Do(req)
		if err != nil {
			s.PutErrs.Add(1)
			backoff := time.Duration(100*(attempt+1)) * time.Millisecond
			slog.Debug("put error red", "key", key, "err", err, "backoff", backoff)
			time.Sleep(backoff)
			continue
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return true
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			s.RateHits.Add(1)
			backoff := time.Duration(200*(attempt+1)) * time.Millisecond
			slog.Warn("put rate limit / 5xx", "key", key, "status", resp.StatusCode, "backoff", backoff)
			time.Sleep(backoff)
			continue
		}
		s.PutErrs.Add(1)
		slog.Warn("put falló", "key", key, "status", resp.StatusCode)
		return false
	}
	slog.Error("put agotó reintentos", "key", key)
	return false
}

func (s *TodusStore) Delete(key string) bool {
	targetURL := s.buildURL(key)
	req, err := s.newRequest(http.MethodDelete, targetURL, nil)
	if err != nil {
		return false
	}
	resp, err := s.client.Do(req)
	if err != nil {
		slog.Debug("delete error red", "key", key, "err", err)
		return false
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	s.Deletes.Add(1)
	return resp.StatusCode == 200 || resp.StatusCode == 202 || resp.StatusCode == 204 || resp.StatusCode == 404
}
