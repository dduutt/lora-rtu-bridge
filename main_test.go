package main

import (
	"context"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"

	"lora-rtu-bridge/internal/config"
	"lora-rtu-bridge/internal/gateway"
)

func TestAcceptGatewaysWhitelistAndNoLeak(t *testing.T) {
	before := runtime.NumGoroutine()

	gc := &config.GatewayConfig{
		Name:   "gw1",
		ID:     [4]byte{0, 0, 0, 1},
		Port:   15001,
		Routes: map[byte]config.Route{},
	}
	cfg := config.Config{
		Mode:                 "prod",
		GatewayListen:        ":15000",
		MaxClientsPerGateway: 2,
		QueueSize:            4,
		ResponseTimeout:      120 * time.Millisecond,
		DrainWindow:          80 * time.Millisecond,
		InterRequestGap:      10 * time.Millisecond,
		ClientReadTimeout:    5 * time.Second,
	}
	log := gateway.NewDiscardLogger()
	gw := gateway.New(gc, cfg, log)
	gwByID := map[[4]byte]*gateway.Gateway{gc.ID: gw}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		gw.Run(ctx)
	}()
	go func() {
		defer wg.Done()
		acceptGateways(ctx, ln, gwByID, log)
	}()

	// Unknown gateway ID must be rejected
	bad, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	_, _ = bad.Write([]byte{9, 9, 9, 9})
	_ = bad.SetReadDeadline(time.Now().Add(time.Second))
	var tmp [1]byte
	if _, err := bad.Read(tmp[:]); err == nil {
		t.Fatal("expected unknown gateway connection to be closed")
	}
	_ = bad.Close()

	// Valid gateway ID connects
	good, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	_, _ = good.Write(gc.ID[:])
	deadline := time.Now().Add(time.Second)
	for !gw.Online() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !gw.Online() {
		t.Fatal("valid gateway did not come online")
	}

	_ = good.Close()
	cancel()
	_ = ln.Close()
	wg.Wait()

	time.Sleep(30 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > before+1 {
		t.Fatalf("goroutine leak suspected: before=%d after=%d", before, after)
	}
}
