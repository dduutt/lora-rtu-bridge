package gateway

import (
	"bytes"
	"context"
	"io"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"

	"lora-rtu-bridge/internal/config"
	"lora-rtu-bridge/internal/modbus"
)

func makeValidRTU(addr byte, qty uint16, fill byte) []byte {
	byteCount := int(qty) * 2
	frame := make([]byte, 3+byteCount)
	frame[0] = addr
	frame[1] = modbus.FCReadHolding
	frame[2] = byte(byteCount)
	for i := 0; i < byteCount; i++ {
		frame[3+i] = fill + byte(i)
	}
	return modbus.AppendCRC(frame)
}

func testGatewayAndConfig() (*config.GatewayConfig, config.Config) {
	gc := &config.GatewayConfig{
		Name: "gw1",
		ID:   [4]byte{0, 0, 0, 1},
		Port: 15001,
		Routes: map[byte]config.Route{
			1: {UnitID: 1, NodeName: "m1", NodeID: [4]byte{0x00, 0x20, 0x97, 0x13}, MeterAddr: 1},
			2: {UnitID: 2, NodeName: "m2", NodeID: [4]byte{0x00, 0x20, 0x97, 0x14}, MeterAddr: 2},
		},
	}
	cfg := config.Config{
		Mode:                 "dev",
		GatewayListen:        ":15000",
		MaxClientsPerGateway: 2,
		QueueSize:            4,
		ResponseTimeout:      120 * time.Millisecond,
		DrainWindow:          80 * time.Millisecond,
		InterRequestGap:      10 * time.Millisecond,
		ClientReadTimeout:    5 * time.Second,
	}
	return gc, cfg
}

func makeReq(gw *Gateway, txID uint16, unitID byte, qty uint16) *request {
	return &request{
		txID:       txID,
		unitID:     unitID,
		route:      gw.gc.Routes[unitID],
		startAddr:  0,
		qty:        qty,
		enqueuedAt: time.Now(),
		done:       make(chan []byte, 1),
	}
}

func waitOnline(t *testing.T, gw *Gateway) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for !gw.Online() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !gw.Online() {
		t.Fatal("gateway did not come online")
	}
}

func TestGatewaySplitTimeoutDrainAndNoise(t *testing.T) {
	before := runtime.NumGoroutine()
	gc, cfg := testGatewayAndConfig()
	gw := New(gc, cfg, NewDiscardLogger())
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		gw.Run(ctx)
	}()

	serverConn, peer := net.Pipe()
	gw.ReplaceConn(serverConn)
	waitOnline(t, gw)

	node1 := gc.Routes[1].NodeID
	rtu1 := makeValidRTU(1, 29, 0x10)

	// 1. Slow split packet with leading noise rescued without disconnect
	req1 := makeReq(gw, 1, 1, 29)
	go func() {
		buf := make([]byte, 12)
		_, _ = io.ReadFull(peer, buf)
		_, _ = peer.Write([]byte("\r\nERR-1\r\n"))
		_, _ = peer.Write([]byte{0x00, 0x20, 0x99, 0x99, 0x01, 0x03})
		_, _ = peer.Write(append(append([]byte(nil), node1[:]...), rtu1[:8]...))
		time.Sleep(30 * time.Millisecond)
		_, _ = peer.Write(append(append([]byte(nil), node1[:]...), rtu1[8:]...))
	}()
	if !gw.submit(req1) {
		t.Fatal("submit req1 failed")
	}
	resp1 := <-req1.done
	if len(resp1) != 7+len(rtu1)-3 || !bytes.Equal(resp1[7:], rtu1[1:len(rtu1)-2]) {
		t.Fatalf("unexpected split response: %X", resp1)
	}

	// 2. Half packet -> timeout 0x0B + drain eats late tail; gateway stays online
	req2 := makeReq(gw, 2, 1, 29)
	go func() {
		buf := make([]byte, 12)
		_, _ = io.ReadFull(peer, buf)
		_, _ = peer.Write(append(append([]byte(nil), node1[:]...), rtu1[:10]...))
		time.Sleep(cfg.ResponseTimeout + 20*time.Millisecond)
		_, _ = peer.Write(append(append([]byte(nil), node1[:]...), rtu1[10:]...))
	}()
	gw.submit(req2)
	resp2 := <-req2.done
	if len(resp2) != 9 || resp2[7] != modbus.FCReadExc || resp2[8] != modbus.ExcGatewayNoResp {
		t.Fatalf("expected 0x0B timeout, got %X", resp2)
	}
	if !gw.Online() {
		t.Fatal("gateway should stay online after timeout")
	}

	// 3. CRC flip -> immediate 0x0B, gateway stays online
	req3 := makeReq(gw, 3, 1, 29)
	badCRC := append([]byte(nil), rtu1...)
	badCRC[len(badCRC)-1] ^= 0xFF
	go func() {
		buf := make([]byte, 12)
		_, _ = io.ReadFull(peer, buf)
		_, _ = peer.Write(append(append([]byte(nil), node1[:]...), badCRC...))
	}()
	gw.submit(req3)
	resp3 := <-req3.done
	if len(resp3) != 9 || resp3[8] != modbus.ExcGatewayNoResp {
		t.Fatalf("expected 0x0B on CRC fail, got %X", resp3)
	}
	if !gw.Online() {
		t.Fatal("gateway should stay online after CRC fail")
	}

	// 4. Subsequent normal request on meter 2 works cleanly
	req4 := makeReq(gw, 4, 2, 2)
	rtu2 := makeValidRTU(2, 2, 0x30)
	node2 := gc.Routes[2].NodeID
	go func() {
		buf := make([]byte, 12)
		_, _ = io.ReadFull(peer, buf)
		_, _ = peer.Write(append(append([]byte(nil), node2[:]...), rtu2...))
	}()
	gw.submit(req4)
	resp4 := <-req4.done
	if len(resp4) != 7+len(rtu2)-3 || resp4[6] != 2 || !bytes.Equal(resp4[7:], rtu2[1:len(rtu2)-2]) {
		t.Fatalf("meter 2 request failed after errors: %X", resp4)
	}

	// 5. Connection replacement during in-flight request returns 0x0B immediately
	req5 := makeReq(gw, 5, 1, 29)
	newServer, newPeer := net.Pipe()
	go func() {
		buf := make([]byte, 12)
		_, _ = io.ReadFull(peer, buf)
		gw.ReplaceConn(newServer)
	}()
	gw.submit(req5)
	resp5 := <-req5.done
	if len(resp5) != 9 || resp5[8] != modbus.ExcGatewayNoResp {
		t.Fatalf("expected 0x0B on replacement, got %X", resp5)
	}

	// 6. New connection flushes stale garbage and serves cleanly
	req6 := makeReq(gw, 6, 1, 2)
	rtu6 := makeValidRTU(1, 2, 0x40)
	go func() {
		_, _ = newPeer.Write([]byte{0xDE, 0xAD, 0xBE, 0xEF})
		buf := make([]byte, 12)
		_, _ = io.ReadFull(newPeer, buf)
		_, _ = newPeer.Write(append(append([]byte(nil), node1[:]...), rtu6...))
	}()
	time.Sleep(25 * time.Millisecond)
	gw.submit(req6)
	resp6 := <-req6.done
	if len(resp6) != 7+len(rtu6)-3 || !bytes.Equal(resp6[7:], rtu6[1:len(rtu6)-2]) {
		t.Fatalf("new connection request failed: %X", resp6)
	}

	_ = peer.Close()
	_ = newPeer.Close()
	cancel()
	wg.Wait()

	time.Sleep(30 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > before+1 {
		t.Fatalf("goroutine leak suspected: before=%d after=%d", before, after)
	}
}

func TestGatewayQueueCanceledAndExpired(t *testing.T) {
	gc, cfg := testGatewayAndConfig()
	gw := New(gc, cfg, NewDiscardLogger())
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		gw.Run(ctx)
	}()

	serverConn, peer := net.Pipe()
	gw.ReplaceConn(serverConn)
	waitOnline(t, gw)

	blocker := makeReq(gw, 9, 1, 1)
	gw.submit(blocker)
	dl0 := make([]byte, 12)
	if _, err := io.ReadFull(peer, dl0); err != nil {
		t.Fatalf("read blocker downlink: %v", err)
	}

	expired := makeReq(gw, 10, 1, 1)
	expired.enqueuedAt = time.Now().Add(-config.MaxQueueWait - time.Second)
	gw.submit(expired)

	canceledCh := make(chan struct{})
	close(canceledCh)
	canceledReq := makeReq(gw, 11, 1, 1)
	canceledReq.canceled = canceledCh
	gw.submit(canceledReq)

	good := makeReq(gw, 12, 1, 1)
	gw.submit(good)

	rtu := makeValidRTU(1, 1, 0x55)
	node1 := gc.Routes[1].NodeID
	_, _ = peer.Write(append(append([]byte(nil), node1[:]...), rtu...))
	<-blocker.done

	dl := make([]byte, 12)
	if _, err := io.ReadFull(peer, dl); err != nil {
		t.Fatalf("read downlink: %v", err)
	}
	_, _ = peer.Write(append(append([]byte(nil), node1[:]...), rtu...))

	expResp := <-expired.done
	if len(expResp) != 9 || expResp[8] != modbus.ExcGatewayNoResp {
		t.Fatalf("expired should return 0x0B, got %X", expResp)
	}
	goodResp := <-good.done
	if len(goodResp) != 7+len(rtu)-3 || !bytes.Equal(goodResp[7:], rtu[1:len(rtu)-2]) {
		t.Fatalf("good req failed: %X", goodResp)
	}

	_ = peer.Close()
	cancel()
	wg.Wait()
}

func TestClientEvictionLRU(t *testing.T) {
	tr := newClientTracker(2)
	c1a, c1b := net.Pipe()
	c2a, c2b := net.Pipe()
	c3a, c3b := net.Pipe()
	defer c1b.Close()
	defer c2b.Close()
	defer c3b.Close()

	e1 := newClientEntry(c1a)
	e2 := newClientEntry(c2a)
	e2.lastActive.Store(time.Now().Add(-10 * time.Second).UnixNano())
	e1.lastActive.Store(time.Now().UnixNano())

	if ev := tr.add(e1); ev != nil {
		t.Fatalf("unexpected eviction on 1st: %v", ev)
	}
	if ev := tr.add(e2); ev != nil {
		t.Fatalf("unexpected eviction on 2nd: %v", ev)
	}
	ev := tr.add(newClientEntry(c3a))
	if ev != e2 {
		t.Fatalf("expected LRU client e2 evicted, got %v", ev)
	}
	tr.closeAll()
}
