// lora-rtu-bridge startup and accept flow:
// 1. Load & validate config/config.yaml and config/routes.csv
// 2. Start per-gateway workers and TCP listeners (:15000 + client ports)
// 3. Accept USR-LG210 connections, read 4B GWID register packet, check whitelist
// 4. Accept Modbus TCP client connections and dispatch to gw.HandleClient
// 5. Wait for SIGINT/SIGTERM and shut down cleanly
package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"lora-rtu-bridge/internal/config"
	"lora-rtu-bridge/internal/gateway"
)

func main() {
	// 1. Load & validate configuration
	cfg, err := config.LoadConfig(config.DefaultConfigPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		os.Exit(1)
	}
	gwListenPort, err := config.ParseListenPort(cfg.GatewayListen)
	if err != nil {
		fmt.Fprintf(os.Stderr, "gateway_listen error: %v\n", err)
		os.Exit(1)
	}
	gwConfigs, err := config.LoadRoutes(config.DefaultRoutesPath, gwListenPort)
	if err != nil {
		fmt.Fprintf(os.Stderr, "routes error: %v\n", err)
		os.Exit(1)
	}

	log := gateway.NewLogger(cfg.Mode)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// 2. Create gateways and open listeners
	gwByID := make(map[[4]byte]*gateway.Gateway, len(gwConfigs))
	gateways := make([]*gateway.Gateway, 0, len(gwConfigs))
	for _, gc := range gwConfigs {
		gw := gateway.New(gc, cfg, log)
		gwByID[gc.ID] = gw
		gateways = append(gateways, gw)
		log.Info("%s loaded port=%d enabled_meters=%d", gateway.GWTag(gc.Name, gc.ID), gc.Port, len(gc.Routes))
	}

	var listeners []net.Listener
	closeListeners := func() {
		for _, ln := range listeners {
			_ = ln.Close()
		}
	}

	gwLn, err := net.Listen("tcp", cfg.GatewayListen)
	if err != nil {
		log.Warn("listen gateway port %s failed: %v", cfg.GatewayListen, err)
		os.Exit(1)
	}
	listeners = append(listeners, gwLn)

	type clientListener struct {
		gw *gateway.Gateway
		ln net.Listener
	}
	clientListeners := make([]clientListener, 0, len(gateways))
	for _, gw := range gateways {
		gc := gw.Config()
		addr := fmt.Sprintf(":%d", gc.Port)
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			log.Warn("%s listen client port %s failed: %v", gateway.GWTag(gc.Name, gc.ID), addr, err)
			closeListeners()
			os.Exit(1)
		}
		listeners = append(listeners, ln)
		clientListeners = append(clientListeners, clientListener{gw: gw, ln: ln})
	}

	var wg sync.WaitGroup
	for _, gw := range gateways {
		wg.Add(1)
		go func(g *gateway.Gateway) {
			defer wg.Done()
			g.Run(ctx)
		}(gw)
	}

	// 3. Accept USR-LG210 gateways
	wg.Add(1)
	go func() {
		defer wg.Done()
		acceptGateways(ctx, gwLn, gwByID, log)
	}()

	// 4. Accept Modbus TCP clients per gateway port
	for _, cl := range clientListeners {
		wg.Add(1)
		go func(gw *gateway.Gateway, ln net.Listener) {
			defer wg.Done()
			acceptClients(ctx, gw, ln, log)
		}(cl.gw, cl.ln)
	}

	log.Info("started mode=%s gateway_listen=%s gateways=%d queue_size=%d max_clients=%d",
		cfg.Mode, cfg.GatewayListen, len(gateways), cfg.QueueSize, cfg.MaxClientsPerGateway)

	// 5. Graceful shutdown
	<-ctx.Done()
	log.Info("shutting down")
	closeListeners()
	for _, gw := range gateways {
		gw.CloseAllClients()
	}
	wg.Wait()
	log.Info("stopped")
}

func acceptGateways(ctx context.Context, ln net.Listener, gwByID map[[4]byte]*gateway.Gateway, log *gateway.Logger) {
	var regWG sync.WaitGroup
	defer regWG.Wait()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Warn("gateway accept error: %v", err)
			continue
		}

		regWG.Add(1)
		go func(c net.Conn) {
			defer regWG.Done()
			registerGateway(c, gwByID, log)
		}(conn)
	}
}

func registerGateway(c net.Conn, gwByID map[[4]byte]*gateway.Gateway, log *gateway.Logger) {
	gateway.SetKeepAlive(c, config.GatewayKeepAlive)
	_ = c.SetReadDeadline(time.Now().Add(config.RegisterTimeout))
	var id [4]byte
	if _, err := io.ReadFull(c, id[:]); err != nil {
		log.Warn("gateway register read failed remote=%s err=%v", c.RemoteAddr(), err)
		_ = c.Close()
		return
	}
	_ = c.SetReadDeadline(time.Time{})

	gw, ok := gwByID[id]
	if !ok {
		log.Warn("gateway rejected unknown id=%X remote=%s", id[:], c.RemoteAddr())
		_ = c.Close()
		return
	}
	gw.ReplaceConn(c)
}

func acceptClients(ctx context.Context, gw *gateway.Gateway, ln net.Listener, log *gateway.Logger) {
	var cliWG sync.WaitGroup
	defer cliWG.Wait()

	gc := gw.Config()
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Warn("%s client accept error: %v", gateway.GWTag(gc.Name, gc.ID), err)
			continue
		}
		cliWG.Add(1)
		go func(c net.Conn) {
			defer cliWG.Done()
			gw.HandleClient(ctx, c)
		}(conn)
	}
}
