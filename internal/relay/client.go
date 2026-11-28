package relay

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"time"
)

// Client es el cliente del relay Onyx: expone un SOCKS5 local y transporta
// cada conexión TCP (y asociaciones UDP) a través del bucket con el mismo
// protocolo binario que la APK (frames TDV2, lotes TDU2, sobres TDS2/TDS3).
//
// Es el gemelo de SocksServer.kt: mismo protocolo, mismos nombres de claves,
// misma semántica de ventana/ACK/FIN/CLOSE — pero en Go para escritorio,
// benchmarks y pruebas contra el servidor sin necesitar un teléfono.
type Client struct {
	settings *Settings
	store    *TodusStore
}

// NewClient crea el cliente del relay.
func NewClient(settings *Settings) *Client {
	return &Client{
		settings: settings,
		store:    NewTodusStore(settings),
	}
}

// Store expone el cliente del bucket (para métricas/benchmarks).
func (c *Client) Store() *TodusStore { return c.store }

func newSessionID() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// queueSession registra el id de sesión en la cola del worker (slot = hash % 4).
func (c *Client) queueSession(sessionID string) bool {
	slot := 0
	for _, ch := range []byte(sessionID) {
		slot = (slot + int(ch)) % 4
	}
	qKey := QueueKey(slot)
	raw := c.store.Get(qKey, 0)
	entries := []string{}
	if raw != nil {
		for _, line := range bytes.Split(raw, []byte("\n")) {
			s := string(bytes.TrimSpace(line))
			if s != "" && !containsStr(entries, s) {
				entries = append(entries, s)
			}
		}
	}
	entries = append(entries, sessionID)
	if len(entries) > 24 {
		entries = entries[len(entries)-24:]
	}
	body := []byte(joinLines(entries) + "\n")
	return c.store.Put(qKey, body)
}

func containsStr(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

func joinLines(list []string) string {
	out := ""
	for i, v := range list {
		if i > 0 {
			out += "\n"
		}
		out += v
	}
	return out
}

// waitForVps sondea el estado de la sesión hasta ready/error (con backoff
// ligero si la VPS no publica nada, igual que la APK).
func (c *Client) waitForVps(ctx context.Context, sessionID string) (json.RawMessage, bool) {
	deadline := time.Now().Add(c.settings.ConnectTimeout)
	missedPolls := 0
	interval := c.settings.PollInterval
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return nil, false
		default:
		}
		raw := c.store.Get(StatusKey(sessionID), 0)
		makingProgress := false
		if raw != nil {
			var status StatusMessage
			if err := json.Unmarshal(raw, &status); err == nil {
				if status.State == "ready" || status.State == "error" {
					return raw, true
				}
				makingProgress = true
			}
		}
		if !makingProgress {
			missedPolls++
			if missedPolls%3 == 0 && interval < c.settings.QueuePollInterval {
				interval *= 2
				if interval > c.settings.QueuePollInterval {
					interval = c.settings.QueuePollInterval
				}
			}
		}
		select {
		case <-ctx.Done():
			return nil, false
		case <-time.After(interval):
		}
	}
	return nil, false
}

// waitForWindowC2s bloquea mientras la ventana de subida esté llena.
func (c *Client) waitForWindowC2s(ctx context.Context, sessionID string, sequence uint64, lastAck *uint64, stopCh <-chan struct{}) bool {
	polls := 0
	for sequence-*lastAck >= uint64(c.settings.WindowSize) {
		select {
		case <-ctx.Done():
			return false
		case <-stopCh:
			return false
		default:
		}
		if raw := c.store.Get(AckKey("c2s", sessionID), 0); raw != nil {
			if v := DecodeCounter(raw); v > *lastAck {
				*lastAck = v
			}
		}
		if sequence-*lastAck < uint64(c.settings.WindowSize) {
			return true
		}
		if c.store.Get(CloseKey(sessionID), 0) != nil {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-stopCh:
			return false
		case <-time.After(c.settings.PollInterval):
		}
		if polls++; polls > 1200 {
			return false
		}
	}
	return true
}

// RelaySessionTCP transporta una conexión TCP local a través del relay.
// Bloquea hasta que alguna de las dos direcciones termina.
func (c *Client) RelaySessionTCP(ctx context.Context, local net.Conn, host string, port int) error {
	sessionID := newSessionID()
	target, _ := json.Marshal(map[string]interface{}{
		"version": 2,
		"mode":    "tcp",
		"host":    host,
		"port":    port,
		"created": float64(time.Now().UnixNano()) / 1e9,
	})
	if !c.store.Put(TargetKey(sessionID), target) || !c.queueSession(sessionID) {
		return fmt.Errorf("no se pudo registrar la sesión %s en el relay", sessionID)
	}
	slog.Info("[+] CONNECT", "addr", net.JoinHostPort(host, strconv.Itoa(port)), "session", shortID(sessionID))

	statusRaw, ok := c.waitForVps(ctx, sessionID)
	if !ok {
		c.closeSession(sessionID)
		return fmt.Errorf("timeout esperando al relay para %s:%d", host, port)
	}
	var status StatusMessage
	json.Unmarshal(statusRaw, &status)
	if status.State != "ready" {
		c.closeSession(sessionID)
		return fmt.Errorf("relay rechazó la sesión: %s", status.Message)
	}

	stopCh := make(chan struct{})
	var once sync.Once
	stop := func() { once.Do(func() { close(stopCh) }) }
	defer stop()

	var wg sync.WaitGroup
	wg.Add(2)

	// Subida: local → bucket (c2s) con coalescing de lecturas: acumula hasta
	// ChunkSize o la ventana idle de TCPCoalesceMS (igual que el batching TCP
	// de la APK y el coalescing s2c del servidor).
	go func() {
		defer wg.Done()
		var seq uint64
		var lastAck uint64
		buf := make([]byte, c.settings.ChunkSize)
		filled := 0
		idleTimeout := 250 * time.Millisecond
		coalesce := c.settings.TCPCoalesceMS
		if coalesce <= 0 {
			coalesce = time.Millisecond
		}
		done := false

		flush := func() bool {
			if filled == 0 {
				return true
			}
			if !c.putFrameC2s(ctx, sessionID, &seq, &lastAck, buf[:filled], stopCh) {
				return false
			}
			filled = 0
			return true
		}

		deadline := idleTimeout
		for !done {
			select {
			case <-ctx.Done():
				flush()
				c.store.Put(FinKey("c2s", sessionID), EncodeCounter(seq))
				return
			case <-stopCh:
				flush()
				c.store.Put(FinKey("c2s", sessionID), EncodeCounter(seq))
				return
			default:
			}
			local.SetReadDeadline(time.Now().Add(deadline))
			n, err := local.Read(buf[filled:])
			if n > 0 {
				filled += n
				if filled >= c.settings.ChunkSize {
					if !flush() {
						done = true
						break
					}
				}
				deadline = coalesce
				continue
			}
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				if !flush() {
					done = true
					break
				}
				deadline = idleTimeout
				continue
			}
			// EOF o error: volcar y cerrar la subida.
			flush()
			done = true
		}
		c.store.Put(FinKey("c2s", sessionID), EncodeCounter(seq))
	}()

	// Bajada: bucket (s2c) → local.
	var downErr error
	go func() {
		defer wg.Done()
		var seq uint64
		var sinceAck int
		lastAckTime := time.Now()
		missed := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-stopCh:
				return
			default:
			}
			raw := c.store.Get(DataKey("s2c", sessionID, seq), 0)
			if raw != nil {
				payload, err := DecodeFrame(raw, seq)
				if err != nil {
					slog.Warn("decode s2c", "session", shortID(sessionID), "seq", seq, "err", err)
				} else if len(payload) > 0 {
					if _, werr := local.Write(payload); werr != nil {
						downErr = werr
						return
					}
				}
				if c.settings.DeleteAfterRead {
					c.store.Delete(DataKey("s2c", sessionID, seq))
				}
				seq++
				sinceAck++
				missed = 0
				if sinceAck >= c.settings.AckEvery || time.Since(lastAckTime) > time.Second {
					c.store.Put(AckKey("s2c", sessionID), EncodeCounter(seq))
					sinceAck = 0
					lastAckTime = time.Now()
				}
				continue
			}
			if fin := c.store.Get(FinKey("s2c", sessionID), 0); fin != nil && seq >= DecodeCounter(fin) {
				if sinceAck > 0 {
					c.store.Put(AckKey("s2c", sessionID), EncodeCounter(seq))
				}
				if tc, ok := local.(*net.TCPConn); ok {
					tc.CloseWrite()
				}
				return
			}
			if c.store.Get(CloseKey(sessionID), 0) != nil {
				return
			}
			missed++
			interval := c.settings.PollInterval
			if missed >= 3 {
				d := c.settings.PollInterval * time.Duration(1<<(missed/3))
				if d > 2*time.Second {
					d = 2 * time.Second
				}
				interval = d
			}
			select {
			case <-ctx.Done():
				return
			case <-stopCh:
				return
			case <-time.After(interval):
			}
		}
	}()

	wg.Wait()
	stop()
	c.closeSession(sessionID)
	return downErr
}

func (c *Client) putFrameC2s(ctx context.Context, sessionID string, seq, lastAck *uint64, data []byte, stopCh <-chan struct{}) bool {
	if !c.waitForWindowC2s(ctx, sessionID, *seq, lastAck, stopCh) {
		return false
	}
	frame := EncodeFrame(*seq, data)
	if !c.store.Put(DataKey("c2s", sessionID, *seq), frame) {
		return false
	}
	*seq++
	return true
}

func (c *Client) closeSession(sessionID string) {
	c.store.Put(CloseKey(sessionID), []byte("client-finished"))
}

// ServeSOCKS5 arranca el servidor SOCKS5 local (CONNECT + UDP ASSOCIATE).
// Es el punto de entrada del binario onyx-client.
func (c *Client) ServeSOCKS5(ctx context.Context, addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	slog.Info("onyx-client SOCKS5 escuchando", "addr", addr, "bucket", c.settings.BaseURL)
	go func() {
		<-ctx.Done()
		ln.Close()
	}()
	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return nil
			default:
				return err
			}
		}
		go c.handleSOCKS(ctx, conn)
	}
}

func (c *Client) handleSOCKS(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	sessCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	buf := make([]byte, 512)
	// Saludo: VER NMETHODS METHODS.
	if _, err := io.ReadFull(conn, buf[:2]); err != nil {
		return
	}
	nmethods := int(buf[1])
	if _, err := io.ReadFull(conn, buf[:nmethods]); err != nil {
		return
	}
	if _, err := conn.Write([]byte{0x05, 0x00}); err != nil {
		return
	}

	// Petición: VER CMD RSV ATYP DST.ADDR DST.PORT.
	head := make([]byte, 4)
	if _, err := io.ReadFull(conn, head); err != nil {
		return
	}
	atyp := head[3]
	var host string
	switch atyp {
	case 0x01:
		b := make([]byte, 4)
		io.ReadFull(conn, b)
		host = net.IP(b).String()
	case 0x03:
		l := make([]byte, 1)
		io.ReadFull(conn, l)
		b := make([]byte, l[0])
		io.ReadFull(conn, b)
		host = string(b)
	case 0x04:
		b := make([]byte, 16)
		io.ReadFull(conn, b)
		host = net.IP(b).String()
	default:
		return
	}
	portBytes := make([]byte, 2)
	io.ReadFull(conn, portBytes)
	port := int(portBytes[0])<<8 | int(portBytes[1])

	switch head[1] {
	case 0x01: // CONNECT
		// Responder éxito ANTES de relayar: el cliente SOCKS no envía
		// datos hasta recibir 05 00 (VER REP RSV ATYP BND.ADDR BND.PORT).
		if _, err := conn.Write([]byte{0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0}); err != nil {
			return
		}
		if err := c.RelaySessionTCP(sessCtx, conn, host, port); err != nil {
			slog.Warn("sesión tcp terminó con error", "err", err)
		}
	case 0x03: // UDP ASSOCIATE
		c.relayUDPAssociate(sessCtx, conn, host, port)
	default:
		conn.Write([]byte{0x05, 0x07, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
	}
}

// relayUDPAssociate implementa UDP ASSOCIATE del SOCKS5 sobre el relay.
func (c *Client) relayUDPAssociate(ctx context.Context, control net.Conn, clientHost string, clientPort int) {
	sessionID := newSessionID()
	target, _ := json.Marshal(map[string]interface{}{
		"version": 2,
		"mode":    "udp",
		"created": float64(time.Now().UnixNano()) / 1e9,
	})
	if !c.store.Put(TargetKey(sessionID), target) || !c.queueSession(sessionID) {
		control.Write([]byte{0x05, 0x01, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		return
	}
	if _, ok := c.waitForVps(ctx, sessionID); !ok {
		control.Write([]byte{0x05, 0x04, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		return
	}

	local := control.LocalAddr().(*net.TCPAddr)
	udpConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: local.IP, Port: 0})
	if err != nil {
		control.Write([]byte{0x05, 0x01, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		return
	}
	defer udpConn.Close()

	ipBytes := local.IP.To4()
	atyp := byte(0x01)
	if ipBytes == nil {
		ipBytes = local.IP.To16()
		atyp = byte(0x04)
	}
	port := udpConn.LocalAddr().(*net.UDPAddr).Port
	reply := append([]byte{0x05, 0x00, 0x00, atyp}, ipBytes...)
	reply = append(reply, byte(port>>8), byte(port))
	control.Write(reply)
	slog.Info("[+] UDP ASSOCIATE", "relay_port", port, "session", shortID(sessionID))

	// Hilo de control: EOF del cliente == cierre de la asociación.
	controlDone := make(chan struct{})
	go func() {
		defer close(controlDone)
		io.Copy(io.Discard, control)
	}()

	var upSeq uint64
	var downSeq uint64
	lastActivity := time.Now()
	stop := false
	buf := make([]byte, 65535)

	for !stop {
		select {
		case <-ctx.Done():
			stop = true
		case <-controlDone:
			stop = true
		default:
		}
		if time.Since(lastActivity) > c.settings.SessionMaxDuration {
			break
		}

		// Datagramas locales (con cabecera SOCKS5) → lotes UDP c2s.
		udpConn.SetReadDeadline(time.Now().Add(c.settings.UDPPollInterval))
		var batch []UDPPacket
		var batchBytes int
		deadline := time.Now().Add(c.settings.UDPBatchDelayMS)
		for len(batch) < c.settings.UDPBatchCount && batchBytes < c.settings.UDPBatchMaxBytes {
			n, raddr, err := udpConn.ReadFromUDP(buf)
			if err != nil {
				break
			}
			pkt, ok := parseSocksUdpPacket(buf[:n])
			if !ok {
				continue
			}
			batch = append(batch, pkt)
			batchBytes += n
			_ = raddr
			if time.Now().After(deadline) {
				break
			}
		}
		if len(batch) > 0 {
			body, err := EncodeUDPBatch(upSeq, batch)
			if err == nil && c.store.Put(UDPDataKey("c2s", sessionID, upSeq), body) {
				upSeq++
				lastActivity = time.Now()
			}
		}

		// Lotes s2c → datagramas locales.
		if raw := c.store.Get(UDPDataKey("s2c", sessionID, downSeq), 0); raw != nil {
			if records, err := DecodeUDPBatch(raw, downSeq); err == nil {
				for _, rec := range records {
					wrapped := buildSocksUdpPacket(rec.Host, int(rec.Port), rec.Payload)
					udpConn.Write(wrapped)
				}
				if c.settings.DeleteAfterRead {
					c.store.Delete(UDPDataKey("s2c", sessionID, downSeq))
				}
				downSeq++
				lastActivity = time.Now()
			}
		}

		select {
		case <-controlDone:
			stop = true
		default:
		}
	}

	c.store.Put(FinKey("c2s", sessionID), EncodeCounter(upSeq))
	c.closeSession(sessionID)
}

// parseSocksUdpPacket decodifica RSV(2) FRAG(1) ATYP DST.ADDR DST.PORT DATA.
func parseSocksUdpPacket(packet []byte) (UDPPacket, bool) {
	if len(packet) < 4 {
		return UDPPacket{}, false
	}
	if packet[0] != 0 || packet[1] != 0 {
		return UDPPacket{}, false
	}
	frag := packet[2]
	if frag != 0 {
		return UDPPacket{}, false // sin fragmentación
	}
	atyp := packet[3]
	offset := 4
	var host string
	switch atyp {
	case 0x01:
		if len(packet) < offset+4+2 {
			return UDPPacket{}, false
		}
		host = net.IP(packet[offset : offset+4]).String()
		offset += 4
	case 0x04:
		if len(packet) < offset+16+2 {
			return UDPPacket{}, false
		}
		host = net.IP(packet[offset : offset+16]).String()
		offset += 16
	case 0x03:
		if len(packet) < offset+1 {
			return UDPPacket{}, false
		}
		l := int(packet[offset])
		offset++
		if len(packet) < offset+l+2 {
			return UDPPacket{}, false
		}
		host = string(packet[offset : offset+l])
		offset += l
	default:
		return UDPPacket{}, false
	}
	port := int(packet[offset])<<8 | int(packet[offset+1])
	offset += 2
	if port < 1 || port > 65535 {
		return UDPPacket{}, false
	}
	return UDPPacket{Host: host, Port: uint16(port), Payload: append([]byte(nil), packet[offset:]...)}, true
}

// buildSocksUdpPacket envuelve una respuesta del relay en cabecera SOCKS5.
func buildSocksUdpPacket(host string, port int, payload []byte) []byte {
	ip := net.ParseIP(host)
	var atyp byte
	var addr []byte
	if ip != nil {
		if v4 := ip.To4(); v4 != nil {
			atyp = 0x01
			addr = v4
		} else {
			atyp = 0x04
			addr = ip.To16()
		}
	} else {
		atyp = 0x03
		addr = []byte(host)
	}
	out := []byte{0x00, 0x00, 0x00, atyp}
	if atyp == 0x03 {
		out = append(out, byte(len(addr)))
	}
	out = append(out, addr...)
	out = append(out, byte(port>>8), byte(port))
	return append(out, payload...)
}
