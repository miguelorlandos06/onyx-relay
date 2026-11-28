package relay

import (
	"bufio"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Settings — configuración del relay (servidor) y del cliente.
//
// PERFIL ONYX v2.0: el bucket (https://s3.todus.cu/public/onyx/vpn) no impone
// rate limit, así que los defaults priorizan VELOCIDAD manteniendo las
// protecciones (backoff, allowlist, shutdown graceful).
//
// Sincronización con la APK OnyxVPN (RelaySettings.kt v2.0):
//
//	Parámetro        Servidor (aquí)   APK (Kotlin)
//	──────────────────────────────────────────────────────
//	WINDOW_SIZE       32                32
//	ACK_EVERY         8                 8
//	CHUNK_SIZE        2097152 (s2c)     524288 (c2s)
//	UDP_BATCH_COUNT   128               128
//	UDP_BATCH_DELAY   10 ms             10 ms
//	UDP_BATCH_MAX     256 KiB           256 KiB
//	UDP_POLL          50 ms             50 ms
//	DELETE_AFTER_READ true              true
//	ENCRYPTION        true (TDS3)       true (TDS3)
//	PROXY_SECRET      <el mismo hex de 64> →  DEFAULT_SECRET_HEX
type Settings struct {
	BaseURL      string
	SharedSecret []byte
	VerifyTLS    bool
	// HostHeader opcional (camuflaje tipo domain-fronting; vacío = Host real).
	HostHeader   string
	UserAgent    string
	PollInterval time.Duration
	ChunkSize    int
	WindowSize   int
	AckEvery     int
	// TCPCoalesceMS: ventana de acumulación de lecturas TCP antes de
	// publicar un frame (coalescing). Sin esto, cada Read() del socket
	// genera un PUT pequeño: con RTT alto el throughput se derrumba.
	TCPCoalesceMS     time.Duration
	HTTPTimeout       time.Duration
	HTTPRetries       int
	ConnectTimeout    time.Duration
	WriteTimeout      time.Duration
	QueuePollInterval time.Duration
	MaxSessions       int
	UDPBatchCount     int
	UDPBatchDelayMS   time.Duration
	UDPBatchMaxBytes  int
	UDPMaxFlows       int
	UDPPollInterval   time.Duration
	UDPUploadWorkers  int
	DeleteAfterRead   bool

	// Seguridad y operación.
	EncryptionEnabled  bool
	Allowlist          []string
	HeartbeatInterval  time.Duration
	SessionMaxDuration time.Duration
	ShutdownTimeout    time.Duration
	LogLevel           string

	// Cliente (onyx-client): concurrencia HTTP contra el bucket.
	MaxConcurrentHTTP int
}

func loadEnvFile(path string) {
	file, err := os.Open(path)
	if err != nil {
		return
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.SplitN(line, "=", 2)
		if len(parts) == 2 {
			k := strings.TrimSpace(parts[0])
			v := strings.Trim(strings.TrimSpace(parts[1]), `"'`)
			if _, exists := os.LookupEnv(k); !exists {
				os.Setenv(k, v)
			}
		}
	}
}

func getBool(n string, d bool) bool {
	v, ok := os.LookupEnv(n)
	if !ok {
		return d
	}
	v = strings.ToLower(strings.TrimSpace(v))
	return v == "1" || v == "true" || v == "yes"
}

func getInt(n string, d, min, max int) int {
	v, ok := os.LookupEnv(n)
	if !ok {
		return d
	}
	i, _ := strconv.Atoi(strings.TrimSpace(v))
	if i < min {
		return min
	}
	if i > max {
		return max
	}
	return i
}

func getFloat(n string, d, min, max float64) float64 {
	v, ok := os.LookupEnv(n)
	if !ok {
		return d
	}
	f, _ := strconv.ParseFloat(strings.TrimSpace(v), 64)
	if f < min {
		return min
	}
	if f > max {
		return max
	}
	return f
}

func getString(n, d string) string {
	v, ok := os.LookupEnv(n)
	if !ok {
		return d
	}
	return strings.TrimSpace(v)
}

func parseAllowlist(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// DefaultBaseURL es el buzón OnyxVPN (bucket sin límites).
const DefaultBaseURL = "https://s3.todus.cu/public/onyx/vpn"

// LoadSettings carga la configuración desde .env y variables de entorno.
// Devuelve error explícito en lugar de panic para facilitar diagnóstico.
func LoadSettings() (*Settings, error) {
	cwd, _ := os.Getwd()
	loadEnvFile(filepath.Join(cwd, ".env"))

	baseURL := strings.TrimRight(strings.TrimSpace(os.Getenv("TODUS_BASE_URL")), "/")
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}

	secretHex := strings.TrimSpace(os.Getenv("PROXY_SHARED_SECRET"))
	secretBytes, err := hex.DecodeString(secretHex)
	if err != nil {
		return nil, fmt.Errorf("PROXY_SHARED_SECRET no es hex válido: %w", err)
	}
	if len(secretBytes) < 32 {
		return nil, fmt.Errorf("PROXY_SHARED_SECRET debe ser >= 32 bytes (recibidos %d)", len(secretBytes))
	}

	s := &Settings{
		BaseURL:      baseURL,
		SharedSecret: secretBytes,
		VerifyTLS:    getBool("TODUS_VERIFY_TLS", true),
		HostHeader:   getString("TODUS_HOST_HEADER", ""),
		UserAgent:    getString("USER_AGENT", "curl/8.23.0"),

		// ── PERFIL ONYX v2.0 «E-onyx-4m-w16» (S3 sin límites) ────────────
		// Ganador del benchmark (tests/bench.py, mock RTT 300 ms):
		//   A-estable-v1   0.41 MiB/s ↓   TTFB 6.3 s
		//   B-onyx-2m-w32  1.26 MiB/s ↓   TTFB 4.1 s
		//   C-onyx-2m-w64  1.06 MiB/s ↓   TTFB 3.8 s
		//   D-onyx-4m-w32  1.65 MiB/s ↓   TTFB 4.6 s
		//   E-onyx-4m-w16  1.49 MiB/s ↓   TTFB 3.8 s  ← ELEGIDO
		//   F-onyx-8m-w8   1.88 MiB/s ↓   TTFB 4.8 s
		// E tiene el mejor TTFB con 64 MiB máx en vuelo y objetos de 4 MiB
		// validados contra el bucket real.
		PollInterval:      time.Duration(getFloat("POLL_INTERVAL", 0.05, 0.01, 2.0) * float64(time.Second)),
		ChunkSize:         getInt("CHUNK_SIZE", 4194304, 4096, 8388608), // 4 MiB s2c
		WindowSize:        getInt("WINDOW_SIZE", 16, 1, 128),
		AckEvery:          getInt("ACK_EVERY", 8, 1, 32),
		TCPCoalesceMS:     time.Duration(getInt("TCP_COALESCE_MS", 50, 0, 500)) * time.Millisecond,
		HTTPTimeout:       time.Duration(getFloat("HTTP_TIMEOUT", 20.0, 2.0, 120.0) * float64(time.Second)),
		HTTPRetries:       getInt("HTTP_RETRIES", 4, 0, 10),
		ConnectTimeout:    time.Duration(getFloat("CONNECT_TIMEOUT", 15.0, 3.0, 180.0) * float64(time.Second)),
		WriteTimeout:      time.Duration(getFloat("WRITE_TIMEOUT", 15.0, 1.0, 120.0) * float64(time.Second)),
		QueuePollInterval: time.Duration(getFloat("QUEUE_POLL_INTERVAL", 0.1, 0.05, 10.0) * float64(time.Second)),
		MaxSessions:       getInt("MAX_SESSIONS", 64, 1, 512),
		UDPBatchCount:     getInt("UDP_BATCH_COUNT", 128, 1, 512),
		UDPBatchDelayMS:   time.Duration(getInt("UDP_BATCH_DELAY_MS", 10, 0, 100)) * time.Millisecond,
		UDPBatchMaxBytes:  getInt("UDP_BATCH_MAX_BYTES", 262144, 1200, 2097152), // 256 KiB
		UDPMaxFlows:       getInt("UDP_MAX_FLOWS", 512, 1, 4096),
		UDPPollInterval:   time.Duration(getFloat("UDP_POLL_INTERVAL", 0.05, 0.005, 1.0) * float64(time.Second)),
		UDPUploadWorkers:  getInt("UDP_UPLOAD_WORKERS", 8, 1, 16),
		DeleteAfterRead:   getBool("TODUS_DELETE_AFTER_READ", true),

		// Seguridad y operación.
		EncryptionEnabled:  getBool("ENCRYPTION_ENABLED", true),
		Allowlist:          parseAllowlist(getString("ALLOWLIST", "")),
		HeartbeatInterval:  time.Duration(getFloat("HEARTBEAT_INTERVAL", 60.0, 5.0, 300.0) * float64(time.Second)),
		SessionMaxDuration: time.Duration(getFloat("SESSION_MAX_DURATION", 14400, 60, 21600) * float64(time.Second)),
		ShutdownTimeout:    time.Duration(getFloat("SHUTDOWN_TIMEOUT", 20.0, 5.0, 60.0) * float64(time.Second)),
		LogLevel:           getString("LOG_LEVEL", "info"),

		MaxConcurrentHTTP: getInt("MAX_CONCURRENT_HTTP", 12, 1, 64),
	}

	if len(s.Allowlist) == 0 {
		slog.Warn("ALLOWLIST vacío: el relay aceptará cualquier destino (open proxy si el secreto se filtra)")
	} else {
		slog.Info("allowlist configurado", "rules", len(s.Allowlist))
	}

	return s, nil
}
