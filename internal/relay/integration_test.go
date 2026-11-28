package relay

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// mockS3 emula el bucket (PUT/GET/DELETE anónimos) en memoria.
// Permite inyectar latencia por petición para simular el RTT del bucket real.
type mockS3 struct {
	mu      sync.Map
	latency time.Duration
	srv     *httptest.Server
}

func newMockS3(latency time.Duration) *mockS3 {
	m := &mockS3{latency: latency}
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if m.latency > 0 {
			time.Sleep(m.latency)
		}
		key := strings.TrimPrefix(r.URL.Path, "/")
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			m.mu.Store(key, body)
			w.WriteHeader(200)
		case http.MethodGet:
			if v, ok := m.mu.Load(key); ok {
				w.WriteHeader(200)
				w.Write(v.([]byte))
			} else {
				w.WriteHeader(404)
			}
		case http.MethodDelete:
			m.mu.Delete(key)
			w.WriteHeader(204)
		default:
			w.WriteHeader(405)
		}
	})
	m.srv = httptest.NewServer(mux)
	return m
}

func (m *mockS3) URL() string { return m.srv.URL + "/onyx/vpn" }
func (m *mockS3) Close()      { m.srv.Close() }

// testSettings construye un perfil acotado para las pruebas rápidas.
func testSettings(bucket string) *Settings {
	return &Settings{
		BaseURL:            bucket,
		SharedSecret:       bytes.Repeat([]byte{0xA1}, 32),
		VerifyTLS:          true,
		PollInterval:       20 * time.Millisecond,
		ChunkSize:          64 * 1024,
		WindowSize:         8,
		AckEvery:           2,
		HTTPTimeout:        5 * time.Second,
		HTTPRetries:        2,
		ConnectTimeout:     5 * time.Second,
		WriteTimeout:       5 * time.Second,
		QueuePollInterval:  40 * time.Millisecond,
		MaxSessions:        16,
		UDPBatchCount:      16,
		UDPBatchDelayMS:    5 * time.Millisecond,
		UDPBatchMaxBytes:   64 * 1024,
		UDPMaxFlows:        64,
		UDPPollInterval:    20 * time.Millisecond,
		UDPUploadWorkers:   2,
		DeleteAfterRead:    true,
		EncryptionEnabled:  true,
		HeartbeatInterval:  60 * time.Second,
		SessionMaxDuration: 10 * time.Minute,
		ShutdownTimeout:    3 * time.Second,
		LogLevel:           "error",
		MaxConcurrentHTTP:  8,
		UserAgent:          "curl/8.23.0",
	}
}

// TestClientServerTCPRoundTrip valida el protocolo completo cliente→bucket→
// servidor→destino real (TCP): registro en cola, target, status ready,
// frames c2s/s2c, ACKs, FIN y CLOSE con el sobre TDS3 cifrado.
func TestClientServerTCPRoundTrip(t *testing.T) {
	bucket := newMockS3(0)
	defer bucket.Close()

	// Origen: servidor TCP real que sirve un payload conocido.
	payload := bytes.Repeat([]byte("ONYXRELAY-"), 64*1024) // 576 KiB
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(payload)
	}))
	defer origin.Close()
	originHost, originPort := hostPort(t, origin.URL)

	settings := testSettings(bucket.URL())
	InitLogger("error")

	server := NewServer(settings)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go server.Run(ctx)
	defer func() { cancel(); time.Sleep(200 * time.Millisecond) }()

	client := NewClient(settings)

	// Conexión local simulada (el papel del SOCKS5).
	localSrv, localClient := net.Pipe()
	defer localClient.Close()
	defer localSrv.Close()

	errCh := make(chan error, 1)
	go func() {
		errCh <- client.RelaySessionTCP(ctx, localSrv, originHost, originPort)
	}()

	// Peticiones HTTP a mano sobre el pipe: GET simple.
	fmt.Fprintf(localClient, "GET / HTTP/1.1\r\nHost: origin\r\nConnection: close\r\n\r\n")

	got := make([]byte, 0, len(payload))
	buf := make([]byte, 64*1024)
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) && !bytes.Contains(got, payload) {
		localClient.SetReadDeadline(time.Now().Add(2 * time.Second))
		n, err := localClient.Read(buf)
		if n > 0 {
			got = append(got, buf[:n]...)
		}
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				continue
			}
			break
		}
	}
	localClient.Close()

	// La respuesta debe contener el payload servido por el origen.
	if !bytes.Contains(got, payload) {
		t.Fatalf("round trip incompleto: recibidos %d bytes, falta el payload del origen", len(got))
	}

	// Esperar fin limpio de la sesión cliente.
	select {
	case err := <-errCh:
		if err != nil {
			t.Logf("sesión terminó con: %v (puede ser el pipe cerrado)", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("la sesión TCP no terminó en 10 s")
	}
}

// TestClientServerUDP envía datagramas c2s y comprueba que el relay los
// publica de vuelta (s2c) decodificados.
func TestClientServerUDP(t *testing.T) {
	bucket := newMockS3(0)
	defer bucket.Close()

	// Destino UDP: socket local que hace eco.
	udpAddr, err := net.ResolveUDPAddr("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	echo, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer echo.Close()
	echoPort := echo.LocalAddr().(*net.UDPAddr).Port

	go func() {
		buf := make([]byte, 65535)
		for {
			n, from, err := echo.ReadFromUDP(buf)
			if err != nil {
				return
			}
			echo.WriteToUDP(buf[:n], from)
		}
	}()

	settings := testSettings(bucket.URL())
	InitLogger("error")

	server := NewServer(settings)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go server.Run(ctx)
	defer func() { cancel(); time.Sleep(200 * time.Millisecond) }()

	// Cliente UDP por protocolo (sin SOCKS): registra sesión udp y publica
	// un lote c2s, luego lee el eco s2c.
	c := NewClient(settings)
	sessionID := newSessionID()
	target := fmt.Sprintf(`{"version":2,"mode":"udp","created":%f}`, float64(time.Now().UnixNano())/1e9)
	if !c.store.Put(TargetKey(sessionID), []byte(target)) {
		t.Fatal("put target falló")
	}
	if !c.queueSession(sessionID) {
		t.Fatal("queue falló")
	}
	// Esperar ready.
	deadline := time.Now().Add(10 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		if raw := c.store.Get(StatusKey(sessionID), 0); raw != nil && strings.Contains(string(raw), "ready") {
			ready = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !ready {
		t.Fatal("la sesión UDP nunca quedó ready")
	}

	batch, err := EncodeUDPBatch(0, []UDPPacket{
		{Host: "127.0.0.1", Port: uint16(echoPort), Payload: []byte("ping-udp-onyx")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !c.store.Put(UDPDataKey("c2s", sessionID, 0), batch) {
		t.Fatal("put lote udp falló")
	}

	// Leer la respuesta s2c (eco).
	var gotEcho bool
	for time.Now().Before(deadline) {
		if raw := c.store.Get(UDPDataKey("s2c", sessionID, 0), 0); raw != nil {
			records, err := DecodeUDPBatch(raw, 0)
			if err != nil {
				t.Fatalf("decode s2c: %v", err)
			}
			for _, rec := range records {
				if string(rec.Payload) == "ping-udp-onyx" && rec.Port == uint16(echoPort) {
					gotEcho = true
				}
			}
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !gotEcho {
		t.Fatal("no llegó el eco UDP por el relay")
	}

	c.closeSession(sessionID)
}

func hostPort(t *testing.T, rawURL string) (string, int) {
	t.Helper()
	u := strings.TrimPrefix(rawURL, "http://")
	host, portStr, ok := strings.Cut(u, ":")
	if !ok {
		t.Fatalf("URL sin puerto: %s", rawURL)
	}
	var port int
	fmt.Sscanf(portStr, "%d", &port)
	return host, port
}
