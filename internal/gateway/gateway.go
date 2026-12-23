// Package gateway runs one lock-free sequential goroutine per USR-LG210 gateway.
// Functions are ordered along the live runtime flow:
// Run (offline wait) -> serveConn (4-step loop) -> nextReq -> drainChunkCh -> waitResp -> waitWindow -> readLoop.
package gateway

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"lora-rtu-bridge/internal/config"
	"lora-rtu-bridge/internal/modbus"
)

const (
	chunkQueueSize = 16
	readBufSize    = 512
)

type request struct {
	txID       uint16
	unitID     byte
	route      config.Route
	startAddr  uint16
	qty        uint16
	enqueuedAt time.Time
	canceled   <-chan struct{}
	done       chan []byte // buffered 1
}

func (r *request) reply(frame []byte) {
	select {
	case r.done <- frame:
	default:
	}
}

func (r *request) replyExc(excCode byte) {
	r.reply(modbus.BuildTCPException(r.txID, r.unitID, modbus.FCReadHolding, excCode))
}

func (r *request) isCanceled() bool {
	if r.canceled == nil {
		return false
	}
	select {
	case <-r.canceled:
		return true
	default:
		return false
	}
}

type Gateway struct {
	gc      *config.GatewayConfig
	cfg     config.Config
	log     *Logger
	reqCh   chan *request
	newConn chan net.Conn // buffered 1
	online  atomic.Bool
	clients *clientTracker
}

func New(gc *config.GatewayConfig, cfg config.Config, log *Logger) *Gateway {
	return &Gateway{
		gc:      gc,
		cfg:     cfg,
		log:     log,
		reqCh:   make(chan *request, cfg.QueueSize),
		newConn: make(chan net.Conn, 1),
		clients: newClientTracker(cfg.MaxClientsPerGateway),
	}
}

func (g *Gateway) Config() *config.GatewayConfig { return g.gc }
func (g *Gateway) Online() bool                  { return g.online.Load() }
func (g *Gateway) tag() string                   { return GWTag(g.gc.Name, g.gc.ID) }
func (g *Gateway) reqTag(req *request) string    { return routeTag(g.gc.Name, g.gc.ID, req.route) }

// ReplaceConn hands a newly registered TCP connection to Run/serveConn.
func (g *Gateway) ReplaceConn(conn net.Conn) {
	for {
		select {
		case g.newConn <- conn:
			return
		default:
			select {
			case stale := <-g.newConn:
				_ = stale.Close()
			default:
			}
		}
	}
}

func (g *Gateway) submit(req *request) bool {
	if !g.online.Load() {
		g.log.Devf("%s offline reject", g.reqTag(req))
		req.replyExc(modbus.ExcGatewayNoResp)
		return false
	}
	select {
	case g.reqCh <- req:
		return true
	default:
		g.log.Warn("%s queue full reject", g.reqTag(req))
		req.replyExc(modbus.ExcGatewayNoResp)
		return false
	}
}

// Run waits for a registered gateway connection, replying 0x0B while offline.
func (g *Gateway) Run(ctx context.Context) {
	for {
		var conn net.Conn
		for conn == nil {
			g.online.Store(false)
			select {
			case <-ctx.Done():
				g.drainOfflineReqs()
				return
			case req := <-g.reqCh:
				if !req.isCanceled() {
					req.replyExc(modbus.ExcGatewayNoResp)
				}
			case conn = <-g.newConn:
			}
		}

		if next := g.serveConn(ctx, conn); next != nil {
			g.ReplaceConn(next)
		}
	}
}

func (g *Gateway) drainOfflineReqs() {
	for {
		select {
		case req := <-g.reqCh:
			if !req.isCanceled() {
				req.replyExc(modbus.ExcGatewayNoResp)
			}
		default:
			return
		}
	}
}

// serveConn owns one gateway TCP connection via a strict 4-step sequential loop.
// If a replacement connection arrived while serving, it is returned directly.
func (g *Gateway) serveConn(ctx context.Context, conn net.Conn) net.Conn {
	g.online.Store(true)
	g.log.Info("%s connected remote=%s", g.tag(), conn.RemoteAddr())

	chunkCh := make(chan []byte, chunkQueueSize)
	stopCh := make(chan struct{})
	var readWG sync.WaitGroup
	readWG.Add(1)
	go g.readLoop(conn, chunkCh, stopCh, &readWG)

	closeConn := func(reason string) {
		g.online.Store(false)
		close(stopCh)
		_ = conn.Close()
		readWG.Wait()
		g.log.Info("%s disconnected reason=%s", g.tag(), reason)
	}
	shouldExit := func(nextConn net.Conn, alive bool) (net.Conn, bool) {
		if nextConn != nil {
			closeConn("replaced")
			return nextConn, true
		}
		if !alive {
			reason := "eof-or-read-error"
			if ctx.Err() != nil {
				reason = "shutdown"
			}
			closeConn(reason)
			return nil, true
		}
		return nil, false
	}

	for {
		// 1. Wait for next request (drop idle garbage, skip canceled/expired)
		req, nextConn, alive := g.nextReq(ctx, chunkCh)
		if ret, exit := shouldExit(nextConn, alive); exit {
			return ret
		}
		if req.isCanceled() {
			g.log.Devf("%s skip canceled queued req", g.reqTag(req))
			continue
		}
		if waited := time.Since(req.enqueuedAt); waited > config.MaxQueueWait {
			g.log.Warn("%s queue expired waited=%s", g.reqTag(req), waited)
			req.replyExc(modbus.ExcGatewayNoResp)
			continue
		}

		// 2. Flush any pre-write residue and send downlink frame
		g.drainChunkCh(chunkCh)
		downlink := modbus.BuildDownlinkFrame(req.route.NodeID, req.route.MeterAddr, req.startAddr, req.qty)
		_ = conn.SetWriteDeadline(time.Now().Add(config.GatewayWriteTimeout))
		start := time.Now()
		if _, err := conn.Write(downlink); err != nil {
			g.log.Warn("%s write failed err=%v", g.reqTag(req), err)
			req.replyExc(modbus.ExcGatewayNoResp)
			closeConn("write-error")
			return nil
		}
		g.log.Devf("%s tx=%d TX hex=%X", g.reqTag(req), req.txID, downlink)

		// 3. Collect uplink stream & assemble response within response_timeout
		needDrain, nextConn, alive := g.waitResp(ctx, req, start, chunkCh)
		if ret, exit := shouldExit(nextConn, alive); exit {
			return ret
		}

		// 4. Drain late tail (only on timeout/error) and keep inter_request_gap
		if needDrain && g.cfg.DrainWindow > 0 {
			nextConn, alive = g.waitWindow(ctx, g.cfg.DrainWindow, chunkCh, true, req)
			if ret, exit := shouldExit(nextConn, alive); exit {
				return ret
			}
		}
		if g.cfg.InterRequestGap > 0 {
			nextConn, alive = g.waitWindow(ctx, g.cfg.InterRequestGap, chunkCh, false, req)
			if ret, exit := shouldExit(nextConn, alive); exit {
				return ret
			}
		}
	}
}

func (g *Gateway) nextReq(ctx context.Context, chunkCh <-chan []byte) (*request, net.Conn, bool) {
	for {
		select {
		case <-ctx.Done():
			return nil, nil, false
		case nc := <-g.newConn:
			return nil, nc, true
		case b, ok := <-chunkCh:
			if !ok {
				return nil, nil, false
			}
			g.log.Warn("%s STALE-DROP idle bytes=%d hex=%X", g.tag(), len(b), b)
		case req := <-g.reqCh:
			return req, nil, true
		}
	}
}

func (g *Gateway) drainChunkCh(chunkCh <-chan []byte) {
	for {
		select {
		case b, ok := <-chunkCh:
			if !ok {
				return
			}
			g.log.Devf("%s STALE-DROP pre-write bytes=%d hex=%X", g.tag(), len(b), b)
		default:
			return
		}
	}
}

func (g *Gateway) waitResp(ctx context.Context, req *request, start time.Time, chunkCh <-chan []byte) (needDrain bool, nextConn net.Conn, alive bool) {
	timer := time.NewTimer(g.cfg.ResponseTimeout)
	defer timer.Stop()

	var raw []byte
	segments := 0

	for {
		select {
		case <-ctx.Done():
			req.replyExc(modbus.ExcGatewayNoResp)
			return false, nil, false
		case nc := <-g.newConn:
			g.log.Warn("%s replaced during in-flight request", g.reqTag(req))
			req.replyExc(modbus.ExcGatewayNoResp)
			return false, nc, true
		case <-timer.C:
			elapsedMs := time.Since(start).Milliseconds()
			g.log.Warn("%s tx=%d timeout elapsed_ms=%d segs=%d rawBytes=%d raw=%X", g.reqTag(req), req.txID, elapsedMs, segments, len(raw), raw)
			req.replyExc(modbus.ExcGatewayNoResp)
			return true, nil, true
		case chunk, ok := <-chunkCh:
			if !ok {
				req.replyExc(modbus.ExcGatewayNoResp)
				return false, nil, false
			}
			segments++
			done, nextRaw, drain := g.handleChunk(req, start, raw, chunk, segments)
			if done {
				return drain, nil, true
			}
			raw = nextRaw
		}
	}
}

func (g *Gateway) handleChunk(req *request, start time.Time, raw, chunk []byte, segments int) (done bool, nextRaw []byte, needDrain bool) {
	g.log.Devf("%s RX seg=%d bytes=%d hex=%X", g.reqTag(req), segments, len(chunk), chunk)

	if len(raw)+len(chunk) > config.RawBufLimit {
		g.log.Warn("%s raw buffer overflow bytes=%d", g.reqTag(req), len(raw)+len(chunk))
		req.replyExc(modbus.ExcGatewayNoResp)
		return true, nil, true
	}
	raw = append(raw, chunk...)

	res := modbus.ParseStreamResp(raw, req.route.NodeID, req.route.MeterAddr, req.qty)
	if len(res.Discarded) > 0 {
		g.log.Warn("%s NODE-MISMATCH discarded=%d hex=%X", g.reqTag(req), len(res.Discarded), res.Discarded)
	}
	if !res.Done {
		return false, res.NewRaw, false
	}

	elapsedMs := time.Since(start).Milliseconds()
	if res.OK {
		if segments > 1 || res.Glued > 0 {
			g.log.Info("%s tx=%d SPLIT-OK segs=%d glued=%d span_ms=%d", g.reqTag(req), req.txID, segments, res.Glued, elapsedMs)
		} else if elapsedMs > g.cfg.ResponseTimeout.Milliseconds()*2/3 {
			g.log.Warn("%s tx=%d SLOW-OK elapsed_ms=%d", g.reqTag(req), req.txID, elapsedMs)
		} else {
			g.log.Devf("%s tx=%d OK elapsed_ms=%d", g.reqTag(req), req.txID, elapsedMs)
		}
		req.reply(modbus.BuildTCPResponse(req.txID, req.unitID, res.RTU[:len(res.RTU)-2]))
		return true, nil, false
	}

	if res.Reason == "crc-fail" {
		g.log.Warn("%s tx=%d CRC-FAIL segs=%d glued=%d elapsed_ms=%d raw=%X", g.reqTag(req), req.txID, segments, res.Glued, elapsedMs, raw)
	} else {
		g.log.Warn("%s tx=%d RESP-ERR reason=%s segs=%d glued=%d elapsed_ms=%d raw=%X", g.reqTag(req), req.txID, res.Reason, segments, res.Glued, elapsedMs, raw)
	}
	req.replyExc(modbus.ExcGatewayNoResp)
	return true, nil, true
}

func (g *Gateway) waitWindow(ctx context.Context, d time.Duration, chunkCh <-chan []byte, logStale bool, req *request) (net.Conn, bool) {
	timer := time.NewTimer(d)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil, false
		case nc := <-g.newConn:
			return nc, true
		case b, ok := <-chunkCh:
			if !ok {
				return nil, false
			}
			if logStale {
				g.log.Warn("%s STALE-DROP drain bytes=%d hex=%X", g.reqTag(req), len(b), b)
			} else {
				g.log.Devf("%s STALE-DROP gap bytes=%d hex=%X", g.reqTag(req), len(b), b)
			}
		case <-timer.C:
			return nil, true
		}
	}
}

func (g *Gateway) readLoop(conn net.Conn, chunkCh chan<- []byte, stopCh <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	defer close(chunkCh)

	buf := make([]byte, readBufSize)
	for {
		n, err := conn.Read(buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			select {
			case chunkCh <- chunk:
			case <-stopCh:
				return
			}
		}
		if err != nil {
			return
		}
	}
}
