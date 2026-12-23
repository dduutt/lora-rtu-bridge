package gateway

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"lora-rtu-bridge/internal/config"
	"lora-rtu-bridge/internal/modbus"
)

const (
	mbapHeaderLen  = 6
	minMBAPBodyLen = 2
	maxMBAPBodyLen = 260
	read03BodyLen  = 6
)

// HandleClient owns one Modbus TCP client connection end-to-end:
// 1. Register & evict least-recently-active client if over limit
// 2. Read MBAP header + body
// 3. Validate function / qty / UnitID locally
// 4. Submit request to gateway queue & wait on req.done
// 5. Write response directly back to this client
func (g *Gateway) HandleClient(ctx context.Context, conn net.Conn) {
	SetKeepAlive(conn, config.GatewayKeepAlive)
	entry := newClientEntry(conn)
	if evicted := g.clients.add(entry); evicted != nil {
		g.log.Info("%s client evicted remote=%s", g.tag(), evicted.conn.RemoteAddr())
		evicted.close()
	}
	defer func() {
		g.clients.remove(entry)
		entry.close()
		g.log.Info("%s client closed remote=%s", g.tag(), conn.RemoteAddr())
	}()

	g.log.Info("%s client connected remote=%s", g.tag(), conn.RemoteAddr())

	header := make([]byte, mbapHeaderLen)
	for {
		txID, body, ok := g.readMBAPFrame(conn, header)
		if !ok {
			return
		}
		entry.touch()

		unitID, fc := body[0], body[1]
		if fc != modbus.FCReadHolding {
			g.log.Devf("%s tx=%d unit=%d fc=0x%02X reject exc=0x01", g.tag(), txID, unitID, fc)
			if !writeClient(conn, modbus.BuildTCPException(txID, unitID, fc, modbus.ExcIllegalFunction)) {
				return
			}
			continue
		}
		if len(body) != read03BodyLen {
			g.log.Warn("%s invalid 0x03 request len=%d unit=%d remote=%s", g.tag(), len(body), unitID, conn.RemoteAddr())
			return
		}

		startAddr := binary.BigEndian.Uint16(body[2:4])
		qty := binary.BigEndian.Uint16(body[4:6])
		if errCode := modbus.ValidateReadRequest(fc, qty); errCode != 0 {
			g.log.Devf("%s tx=%d unit=%d qty=%d reject exc=0x%02X", g.tag(), txID, unitID, qty, errCode)
			if !writeClient(conn, modbus.BuildTCPException(txID, unitID, fc, errCode)) {
				return
			}
			continue
		}
		route, exists := g.gc.Routes[unitID]
		if !exists {
			g.log.Warn("%s unit=%d UNIT-NOT-FOUND remote=%s", g.tag(), unitID, conn.RemoteAddr())
			if !writeClient(conn, modbus.BuildTCPException(txID, unitID, fc, modbus.ExcGatewayNoResp)) {
				return
			}
			continue
		}

		req := &request{
			txID:       txID,
			unitID:     unitID,
			route:      route,
			startAddr:  startAddr,
			qty:        qty,
			enqueuedAt: time.Now(),
			canceled:   entry.closed,
			done:       make(chan []byte, 1),
		}
		g.submit(req)

		select {
		case resp := <-req.done:
			if !writeClient(conn, resp) {
				return
			}
		case <-entry.closed:
			return
		case <-ctx.Done():
			return
		}
	}
}

func (g *Gateway) readMBAPFrame(conn net.Conn, header []byte) (uint16, []byte, bool) {
	_ = conn.SetReadDeadline(time.Now().Add(g.cfg.ClientReadTimeout))
	if _, err := io.ReadFull(conn, header); err != nil {
		return 0, nil, false
	}
	txID := binary.BigEndian.Uint16(header[0:2])
	protoID := binary.BigEndian.Uint16(header[2:4])
	length := int(binary.BigEndian.Uint16(header[4:6]))
	if protoID != 0 || length < minMBAPBodyLen || length > maxMBAPBodyLen {
		g.log.Warn("%s invalid MBAP proto=%d len=%d remote=%s", g.tag(), protoID, length, conn.RemoteAddr())
		return 0, nil, false
	}
	body := make([]byte, length)
	if _, err := io.ReadFull(conn, body); err != nil {
		return 0, nil, false
	}
	return txID, body, true
}

func (g *Gateway) CloseAllClients() {
	g.clients.closeAll()
}

func writeClient(conn net.Conn, frame []byte) bool {
	_ = conn.SetWriteDeadline(time.Now().Add(config.ClientWriteTimeout))
	_, err := conn.Write(frame)
	return err == nil
}

func SetKeepAlive(conn net.Conn, period time.Duration) {
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetKeepAlive(true)
		_ = tc.SetKeepAlivePeriod(period)
	}
}

// --- Client connection tracking & LRU eviction ---

type clientEntry struct {
	conn       net.Conn
	lastActive atomic.Int64
	closed     chan struct{}
	closeOnce  sync.Once
}

func newClientEntry(conn net.Conn) *clientEntry {
	e := &clientEntry{conn: conn, closed: make(chan struct{})}
	e.touch()
	return e
}

func (e *clientEntry) touch() {
	e.lastActive.Store(time.Now().UnixNano())
}

func (e *clientEntry) close() {
	e.closeOnce.Do(func() {
		close(e.closed)
		_ = e.conn.Close()
	})
}

type clientTracker struct {
	max     int
	mu      sync.Mutex
	entries []*clientEntry
}

func newClientTracker(max int) *clientTracker {
	return &clientTracker{max: max}
}

func (t *clientTracker) add(e *clientEntry) *clientEntry {
	t.mu.Lock()
	defer t.mu.Unlock()

	var evicted *clientEntry
	if len(t.entries) >= t.max {
		oldestIdx := 0
		oldestTS := t.entries[0].lastActive.Load()
		for i := 1; i < len(t.entries); i++ {
			if ts := t.entries[i].lastActive.Load(); ts < oldestTS {
				oldestTS = ts
				oldestIdx = i
			}
		}
		evicted = t.entries[oldestIdx]
		t.entries = append(t.entries[:oldestIdx], t.entries[oldestIdx+1:]...)
	}
	t.entries = append(t.entries, e)
	return evicted
}

func (t *clientTracker) remove(e *clientEntry) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i, cur := range t.entries {
		if cur == e {
			t.entries = append(t.entries[:i], t.entries[i+1:]...)
			return
		}
	}
}

func (t *clientTracker) closeAll() {
	t.mu.Lock()
	all := append([]*clientEntry(nil), t.entries...)
	t.entries = nil
	t.mu.Unlock()
	for _, e := range all {
		e.close()
	}
}
