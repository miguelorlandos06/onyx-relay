package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type SessionTarget struct {
	Version int    `json:"version"`
	Mode    string `json:"mode"`
	Host    string `json:"host,omitempty"`
	Port    int    `json:"port,omitempty"`
}

type StatusMessage struct {
	State   string  `json:"state"`
	Message string  `json:"message,omitempty"`
	Time    float64 `json:"time"`
}

type Server struct {
	settings       *Settings
	store          *TodusStore
	allow          *Allowlist
	activeSessions atomic.Int64
	sessionsWg     sync.WaitGroup
}

// NewServer crea el servidor relay (worker + sesiones TCP/UDP).
func NewServer(settings *Settings) *Server {
	return &Server{
		settings: settings,
		store:    NewTodusStore(settings),
		allow:    ParseAllowlist(settings.Allowlist),
	}
}

// Store expone el cliente del bucket (métricas en heartbeat/benchmarks).
func (s *Server) Store() *TodusStore { return s.store }

// ActiveSessions devuelve el número de sesiones activas.
func (s *Server) ActiveSessions() int64 { return s.activeSessions.Load() }

func (s *Server) publishStatus(sessionID, state, message string) {
	status := StatusMessage{State: state, Message: message, Time: float64(time.Now().UnixNano()) / 1e9}
	raw, _ := json.Marshal(status)
	if !s.store.Put(StatusKey(sessionID), raw) {
		slog.Warn("publishStatus put falló", "session", shortID(sessionID), "state", state)
	}
}

func shortID(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}

func (s *Server) waitForWindow(ctx context.Context, sessionID, direction string, sequence uint64, stopCh <-chan struct{}, lastAck *uint64) bool {
	ticker := time.NewTicker(s.settings.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-stopCh:
			return false
		default:
		}
		rawAck := s.store.Get(AckKey(direction, sessionID), 0)
		if rawAck != nil {
			val := DecodeCounter(rawAck)
			for {
				old := atomic.LoadUint64(lastAck)
				if val <= old {
					break
				}
				if atomic.CompareAndSwapUint64(lastAck, old, val) {
					break
				}
			}
		}
		if sequence-atomic.LoadUint64(lastAck) < uint64(s.settings.WindowSize) {
			return true
		}
		if s.store.Get(CloseKey(sessionID), 0) != nil {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-stopCh:
			return false
		case <-ticker.C:
		}
	}
}

type UDPFlow struct {
	conn         *net.UDPConn
	replyHost    string
	replyPort    uint16
	responses    chan<- UDPPacket
	stopCh       <-chan struct{}
	closed       chan struct{}
	closeOnce    sync.Once
	lastActivity int64
}

func NewUDPFlow(host string, port uint16, responses chan<- UDPPacket, stopCh <-chan struct{}) (*UDPFlow, error) {
	raddr, err := net.ResolveUDPAddr("udp", fmt.Sprintf("%s:%d", host, port))
	if err != nil {
		return nil, err
	}
	conn, err := net.DialUDP("udp", nil, raddr)
	if err != nil {
		return nil, err
	}
	f := &UDPFlow{
		conn: conn, replyHost: raddr.IP.String(), replyPort: uint16(raddr.Port),
		responses: responses, stopCh: stopCh, closed: make(chan struct{}),
		lastActivity: time.Now().UnixNano(),
	}
	go f.reader()
	return f, nil
}

func (f *UDPFlow) Send(payload []byte) error {
	atomic.StoreInt64(&f.lastActivity, time.Now().UnixNano())
	_, err := f.conn.Write(payload)
	return err
}

func (f *UDPFlow) reader() {
	buf := make([]byte, 65535)
	for {
		select {
		case <-f.stopCh:
			return
		case <-f.closed:
			return
		default:
		}
		f.conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		n, err := f.conn.Read(buf)
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			return
		}
		atomic.StoreInt64(&f.lastActivity, time.Now().UnixNano())
		pkt := UDPPacket{Host: f.replyHost, Port: f.replyPort, Payload: make([]byte, n)}
		copy(pkt.Payload, buf[:n])
		select {
		case f.responses <- pkt:
		case <-time.After(200 * time.Millisecond):
			slog.Debug("udp response channel lleno, paquete descartado", "host", pkt.Host, "port", pkt.Port)
		case <-f.stopCh:
			return
		case <-f.closed:
			return
		}
	}
}

func (f *UDPFlow) Close()                  { f.closeOnce.Do(func() { close(f.closed); f.conn.Close() }) }
func (f *UDPFlow) LastActivity() time.Time { return time.Unix(0, atomic.LoadInt64(&f.lastActivity)) }

func (s *Server) udpDownlinkPublisher(ctx context.Context, sessionID string, responses <-chan UDPPacket, stopCh <-chan struct{}) {
	var seq uint64
	sem := make(chan struct{}, s.settings.UDPUploadWorkers)
	var wg sync.WaitGroup
	defer func() {
		wg.Wait()
		s.store.Put(FinKey("s2c", sessionID), EncodeCounter(seq))
	}()
	for {
		var first UDPPacket
		select {
		case <-ctx.Done():
			return
		case <-stopCh:
			select {
			case first = <-responses:
			default:
				return
			}
		case pkt, ok := <-responses:
			if !ok {
				return
			}
			first = pkt
		case <-time.After(s.settings.UDPPollInterval):
			continue
		}
		batch := []UDPPacket{first}
		bbytes := len(first.Payload)
		deadline := time.Now().Add(s.settings.UDPBatchDelayMS)
		for len(batch) < s.settings.UDPBatchCount && bbytes < s.settings.UDPBatchMaxBytes {
			rem := time.Until(deadline)
			if rem <= 0 {
				break
			}
			select {
			case it, ok := <-responses:
				if !ok {
					break
				}
				batch = append(batch, it)
				bbytes += len(it.Payload)
			case <-time.After(rem):
				break
			}
		}
		sem <- struct{}{}
		wg.Add(1)
		go func(sq uint64, recs []UDPPacket) {
			defer func() { <-sem; wg.Done() }()
			body, _ := EncodeUDPBatch(sq, recs)
			if !s.store.Put(UDPDataKey("s2c", sessionID, sq), body) {
				slog.Warn("udp publisher put falló", "session", shortID(sessionID), "seq", sq)
			}
		}(seq, batch)
		seq++
	}
}

func (s *Server) handleUDPSession(ctx context.Context, sessionID string) {
	stopCh := make(chan struct{})
	var once sync.Once
	stop := func() { once.Do(func() { close(stopCh) }) }
	responses := make(chan UDPPacket, s.settings.UDPMaxFlows*4)
	flows := make(map[string]*UDPFlow)
	var fmu sync.Mutex
	var pubWg sync.WaitGroup
	pubWg.Add(1)
	go func() {
		defer pubWg.Done()
		s.udpDownlinkPublisher(ctx, sessionID, responses, stopCh)
	}()
	s.publishStatus(sessionID, "ready", "")
	slog.Info("udp session iniciada", "session", shortID(sessionID))
	var seq uint64
	lastAct := time.Now()
	closeSeen := false
	defer func() {
		fmu.Lock()
		for _, f := range flows {
			f.Close()
		}
		fmu.Unlock()
		stop()
		pubWg.Wait()
		s.publishStatus(sessionID, "closed", "")
		slog.Info("udp session cerrada", "session", shortID(sessionID), "seq", seq, "flows", len(flows))
	}()
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		if s.store.Get(CloseKey(sessionID), 0) != nil {
			closeSeen = true
		}
		raw := s.store.Get(UDPDataKey("c2s", sessionID, seq), 0)
		if raw == nil {
			if next := s.store.Get(UDPDataKey("c2s", sessionID, seq+1), 0); next != nil {
				slog.Warn("udp salto de seq detectado", "session", shortID(sessionID), "seq", seq)
				seq++
				raw = next
			}
		}
		if raw == nil {
			if closeSeen {
				if fin := s.store.Get(FinKey("c2s", sessionID), 0); fin != nil && seq >= DecodeCounter(fin) {
					break
				}
			}
			if time.Since(lastAct) > 180*time.Second {
				slog.Info("udp session timeout inactividad", "session", shortID(sessionID))
				break
			}
			time.Sleep(s.settings.UDPPollInterval)
			continue
		}
		records, err := DecodeUDPBatch(raw, seq)
		if err == nil {
			if s.settings.DeleteAfterRead {
				s.store.Delete(UDPDataKey("c2s", sessionID, seq))
			}
			seq++
			for _, item := range records {
				if !s.allow.Allow(item.Host, int(item.Port)) {
					slog.Warn("udp destino bloqueado por allowlist", "session", shortID(sessionID), "host", item.Host, "port", item.Port)
					continue
				}
				fk := fmt.Sprintf("%s:%d", item.Host, item.Port)
				fmu.Lock()
				flow, ok := flows[fk]
				if !ok {
					flow, _ = NewUDPFlow(item.Host, item.Port, responses, stopCh)
					if flow != nil {
						flows[fk] = flow
					}
				}
				fmu.Unlock()
				if flow != nil {
					if flow.Send(item.Payload) == nil {
						lastAct = time.Now()
					}
				}
			}
		} else {
			slog.Warn("udp decode batch error", "session", shortID(sessionID), "seq", seq, "err", err)
		}
	}
}

func (s *Server) handleTCPSession(ctx context.Context, sessionID string, target SessionTarget) {
	if !s.allow.Allow(target.Host, target.Port) {
		s.publishStatus(sessionID, "error", "destino no permitido por allowlist")
		slog.Warn("tcp destino bloqueado por allowlist", "session", shortID(sessionID), "host", target.Host, "port", target.Port)
		return
	}
	addr := fmt.Sprintf("%s:%d", target.Host, target.Port)
	remote, err := net.DialTimeout("tcp", addr, s.settings.ConnectTimeout)
	if err != nil {
		s.publishStatus(sessionID, "error", err.Error())
		slog.Warn("tcp dial falló", "session", shortID(sessionID), "addr", addr, "err", err)
		return
	}
	defer remote.Close()
	s.publishStatus(sessionID, "ready", "")
	slog.Info("tcp session iniciada", "session", shortID(sessionID), "addr", addr)

	stopCh := make(chan struct{})
	var once sync.Once
	stop := func() { once.Do(func() { close(stopCh) }) }
	remoteFin := make(chan struct{})
	var rOnce sync.Once
	setFin := func() { rOnce.Do(func() { close(remoteFin) }) }
	var lastAct int64
	atomic.StoreInt64(&lastAct, time.Now().UnixNano())
	var lastAck uint64
	var upWg sync.WaitGroup
	upWg.Add(1)

	// Uplink s2c con COALESCING de lecturas (optimización clave Onyx v2.0):
	// en vez de publicar un PUT por cada Read() del socket (frames de ~64-256 KB
	// que, con RTT alto hacia el bucket, derrumban el throughput a fracciones de
	// MiB/s), se acumulan lecturas hasta llenar ChunkSize o hasta una ventana
	// idle de TCPCoalesceMS. Tráfico interactivo (TLS, keystrokes) añade como
	// mucho TCPCoalesceMS de latencia; tráfico de bulk publica frames completos
	// de 2 MiB → 10× menos PUTs y throughput limitado por el chunk, no por el RTT.
	go func() {
		defer upWg.Done()
		defer setFin()
		var seq uint64
		buf := make([]byte, s.settings.ChunkSize)
		filled := 0
		idleTimeout := 250 * time.Millisecond
		coalesce := s.settings.TCPCoalesceMS
		if coalesce <= 0 {
			coalesce = time.Millisecond
		}

		flush := func() bool {
			if filled == 0 {
				return true
			}
			if !s.waitForWindow(ctx, sessionID, "s2c", seq, stopCh, &lastAck) {
				return false
			}
			if !s.store.Put(DataKey("s2c", sessionID, seq), EncodeFrame(seq, buf[:filled])) {
				slog.Warn("tcp s2c put falló", "session", shortID(sessionID), "seq", seq)
				return false
			}
			seq++
			filled = 0
			atomic.StoreInt64(&lastAct, time.Now().UnixNano())
			return true
		}

		deadline := idleTimeout
		for {
			select {
			case <-ctx.Done():
				flush()
				s.store.Put(FinKey("s2c", sessionID), EncodeCounter(seq))
				return
			case <-stopCh:
				flush()
				s.store.Put(FinKey("s2c", sessionID), EncodeCounter(seq))
				return
			default:
			}
			remote.SetReadDeadline(time.Now().Add(deadline))
			n, err := remote.Read(buf[filled:])
			if n > 0 {
				filled += n
				if filled >= s.settings.ChunkSize {
					if !flush() {
						break
					}
				}
				// Hay datos fluyendo: acumular con ventana corta.
				deadline = coalesce
				continue
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				// Idle: publicar lo acumulado y volver a la espera larga.
				if !flush() {
					break
				}
				deadline = idleTimeout
				continue
			}
			if err == io.EOF {
				slog.Debug("tcp remote EOF", "session", shortID(sessionID), "seq", seq)
			} else {
				slog.Warn("tcp remote read error", "session", shortID(sessionID), "seq", seq, "err", err)
			}
			flush()
			break
		}
		flush()
		s.store.Put(FinKey("s2c", sessionID), EncodeCounter(seq))
	}()

	var seq uint64
	var sinceAck int
	lastAckTime := time.Now()
	clientFin := false
	defer func() {
		stop()
		remote.Close()
		upWg.Wait()
		s.publishStatus(sessionID, "closed", "")
		slog.Info("tcp session cerrada", "session", shortID(sessionID), "seq", seq)
	}()
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		if s.store.Get(CloseKey(sessionID), 0) != nil {
			break
		}
		raw := s.store.Get(DataKey("c2s", sessionID, seq), 0)
		if raw != nil {
			payload, err := DecodeFrame(raw, seq)
			if err == nil && len(payload) > 0 {
				remote.SetWriteDeadline(time.Now().Add(s.settings.WriteTimeout))
				if _, werr := remote.Write(payload); werr != nil {
					slog.Warn("tcp remote write error", "session", shortID(sessionID), "seq", seq, "err", werr)
					break
				}
			} else if err != nil {
				slog.Warn("tcp decode frame error", "session", shortID(sessionID), "seq", seq, "err", err)
			}
			if s.settings.DeleteAfterRead {
				s.store.Delete(DataKey("c2s", sessionID, seq))
			}
			seq++
			sinceAck++
			atomic.StoreInt64(&lastAct, time.Now().UnixNano())
			if sinceAck >= s.settings.AckEvery || time.Since(lastAckTime) > 5*time.Second {
				s.store.Put(AckKey("c2s", sessionID), EncodeCounter(seq))
				sinceAck = 0
				lastAckTime = time.Now()
			}
			continue
		}
		if fin := s.store.Get(FinKey("c2s", sessionID), 0); fin != nil && seq >= DecodeCounter(fin) && !clientFin {
			if sinceAck > 0 {
				s.store.Put(AckKey("c2s", sessionID), EncodeCounter(seq))
			}
			clientFin = true
			if tcp, ok := remote.(*net.TCPConn); ok {
				tcp.CloseWrite()
			}
		}
		remoteDone := false
		select {
		case <-remoteFin:
			remoteDone = true
		default:
		}
		if clientFin && remoteDone {
			break
		}
		last := time.Unix(0, atomic.LoadInt64(&lastAct))
		if time.Since(last) > time.Duration(math.Max(float64(s.settings.HTTPTimeout*3), 90*float64(time.Second))) {
			slog.Info("tcp session timeout inactividad", "session", shortID(sessionID))
			break
		}
		time.Sleep(s.settings.PollInterval)
	}
}

func (s *Server) handleSession(ctx context.Context, sessionID string) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("panic en session", "session", shortID(sessionID), "panic", r)
			s.publishStatus(sessionID, "error", fmt.Sprintf("panic: %v", r))
		}
	}()
	var raw []byte
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return
		default:
		}
		raw = s.store.Get(TargetKey(sessionID), 0)
		if raw != nil {
			break
		}
		time.Sleep(s.settings.PollInterval)
	}
	if raw == nil {
		s.publishStatus(sessionID, "error", "target no encontrado")
		return
	}
	var t SessionTarget
	if err := json.Unmarshal(raw, &t); err != nil {
		s.publishStatus(sessionID, "error", "target inválido: "+err.Error())
		return
	}
	if t.Version != 2 {
		s.publishStatus(sessionID, "error", fmt.Sprintf("versión no soportada: %d", t.Version))
		return
	}
	// Deadline por sesión: asegura no agotar el límite de 6h de GitHub Actions
	// en una sola sesión. Hijo del ctx global para que SIGTERM cancele todo.
	sessionCtx, cancel := context.WithTimeout(ctx, s.settings.SessionMaxDuration)
	defer cancel()
	switch t.Mode {
	case "udp":
		s.handleUDPSession(sessionCtx, sessionID)
	case "tcp":
		s.handleTCPSession(sessionCtx, sessionID, t)
	default:
		s.publishStatus(sessionID, "error", "modo desconocido: "+t.Mode)
	}
}

// seenSet es un conjunto acotado con TTL para evitar fugas de memoria.
type seenSet struct {
	mu      sync.Mutex
	entries map[string]time.Time
	ttl     time.Duration
}

func newSeenSet(ttl time.Duration) *seenSet {
	return &seenSet{entries: make(map[string]time.Time), ttl: ttl}
}

func (s *seenSet) add(id string) {
	s.mu.Lock()
	s.entries[id] = time.Now()
	s.mu.Unlock()
}

func (s *seenSet) has(id string) bool {
	s.mu.Lock()
	_, ok := s.entries[id]
	s.mu.Unlock()
	return ok
}

// sweep elimina entradas más antiguas que TTL.
func (s *seenSet) sweep() {
	s.mu.Lock()
	cutoff := time.Now().Add(-s.ttl)
	for id, t := range s.entries {
		if t.Before(cutoff) {
			delete(s.entries, id)
		}
	}
	s.mu.Unlock()
}

// Run ejecuta el worker hasta que ctx se canela (SIGTERM/SIGINT o timeout).
// Bloquea; al volver espera el shutdown graceful de las sesiones activas.
func (srv *Server) Run(ctx context.Context) {
	active := make(map[string]struct{})
	var lock sync.Mutex
	sem := make(chan struct{}, srv.settings.MaxSessions)
	seen := newSeenSet(srv.settings.SessionMaxDuration * 2)
	sweepTicker := time.NewTicker(5 * time.Minute)
	defer sweepTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			slog.Info("worker detenido (ctx cancelado)")
			srv.shutdown()
			return
		case <-sweepTicker.C:
			seen.sweep()
		default:
		}

		rateLimited := false
		for slot := 0; slot < 4; slot++ {
			data, status := srv.store.GetWithStatus(QueueKey(slot), 0)
			if data == nil {
				if status == StatusRateLimited {
					rateLimited = true
				}
				continue
			}
			for _, line := range strings.Split(string(data), "\n") {
				id := strings.TrimSpace(line)
				if id == "" {
					continue
				}
				lock.Lock()
				if seen.has(id) || len(active) >= srv.settings.MaxSessions {
					lock.Unlock()
					continue
				}
				active[id] = struct{}{}
				seen.add(id)
				lock.Unlock()
				if srv.store.Get(StatusKey(id), 0) != nil {
					lock.Lock()
					delete(active, id)
					lock.Unlock()
					continue
				}
				sem <- struct{}{}
				srv.activeSessions.Add(1)
				srv.sessionsWg.Add(1)
				go func(sID string) {
					defer func() {
						srv.activeSessions.Add(-1)
						srv.sessionsWg.Done()
						lock.Lock()
						delete(active, sID)
						lock.Unlock()
						<-sem
					}()
					srv.handleSession(ctx, sID)
				}(id)
			}
		}

		wait := srv.settings.QueuePollInterval
		if rateLimited {
			wait = srv.settings.QueuePollInterval * 4
			slog.Warn("bucket rate-limitando, backoff extendido", "wait", wait)
		}
		select {
		case <-ctx.Done():
			slog.Info("worker detenido (ctx cancelado)")
			srv.shutdown()
			return
		case <-time.After(wait):
		}
	}
}

// shutdown espera a que las sesiones activas publiquen su estado final o
// agote ShutdownTimeout.
func (srv *Server) shutdown() {
	if srv.activeSessions.Load() > 0 {
		slog.Info("esperando sesiones activas en shutdown", "active", srv.activeSessions.Load(), "timeout", srv.settings.ShutdownTimeout.String())
		done := make(chan struct{})
		go func() { srv.sessionsWg.Wait(); close(done) }()
		select {
		case <-done:
			slog.Info("todas las sesiones cerradas graceful")
		case <-time.After(srv.settings.ShutdownTimeout):
			slog.Warn("shutdown timeout, sesiones restantes forzadas", "active", srv.activeSessions.Load())
		}
	}
	slog.Info("relay detenido")
}

// Heartbeat emite una línea de log periódica (evita la cancelación por
// inactividad de GitHub Actions y da visibilidad de la carga).
func (srv *Server) Heartbeat(ctx context.Context) {
	ticker := time.NewTicker(srv.settings.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			slog.Info("heartbeat",
				"active_sessions", srv.activeSessions.Load(),
				"gets", srv.store.Gets.Load(),
				"puts", srv.store.Puts.Load(),
				"deletes", srv.store.Deletes.Load(),
				"get_errs", srv.store.GetErrs.Load(),
				"put_errs", srv.store.PutErrs.Load(),
				"rate_hits", srv.store.RateHits.Load(),
			)
		}
	}
}
