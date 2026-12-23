package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type simMeter struct {
	unitID  byte
	nodeID  [4]byte
	offline atomic.Bool
	seq     atomic.Uint32
}

type simGateway struct {
	name   string
	id     [4]byte
	port   int
	meters []*simMeter
	byNode map[[4]byte]*simMeter

	connMu       sync.Mutex
	activeConn   net.Conn
	unexpectedDC atomic.Uint64
	replaces     atomic.Uint64
}

type simStats struct {
	reqs       atomic.Uint64
	ok         atomic.Uint64
	exc0B      atomic.Uint64
	otherErr   atomic.Uint64
	crossErr   atomic.Uint64
	timeouts   atomic.Uint64
	reconnects atomic.Uint64
}

func main() {
	gwAddr := flag.String("gw-addr", "127.0.0.1:15000", "bridge gateway listen address")
	portsStr := flag.String("ports", "15001,15002,15003", "comma-separated client ports for 3 gateways")
	duration := flag.Duration("duration", 30*time.Second, "simulation duration")
	summaryEvery := flag.Duration("summary", 30*time.Second, "summary log interval")
	genRoutes := flag.String("gen-routes", "", "if set, write matching 150-meter routes CSV and exit")
	fast := flag.Bool("fast", false, "compress delays for quick smoke testing")
	flag.Parse()

	var ports []int
	for _, p := range strings.Split(*portsStr, ",") {
		var port int
		if _, err := fmt.Sscanf(strings.TrimSpace(p), "%d", &port); err != nil {
			fmt.Fprintf(os.Stderr, "invalid port %q\n", p)
			os.Exit(1)
		}
		ports = append(ports, port)
	}
	if len(ports) != 3 {
		fmt.Fprintln(os.Stderr, "expected exactly 3 ports")
		os.Exit(1)
	}

	gws := buildSimGateways(ports)
	if *genRoutes != "" {
		if err := writeRoutesCSV(*genRoutes, gws); err != nil {
			fmt.Fprintf(os.Stderr, "write routes: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("wrote 150-meter routes to %s\n", *genRoutes)
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *duration)
	defer cancel()

	var st simStats
	var wg sync.WaitGroup

	for i, gw := range gws {
		wg.Add(2)
		go func(idx int, g *simGateway) {
			defer wg.Done()
			runSimGateway(ctx, *gwAddr, g, *fast)
		}(i, gw)
		go func(idx int, g *simGateway) {
			defer wg.Done()
			runSimClient(ctx, g, &st, *fast)
		}(i, gw)
	}

	// Fault injector: unknown gateway probe, occasional duplicate GWID replace, and meter flap.
	wg.Add(1)
	go func() {
		defer wg.Done()
		runFaultInjector(ctx, *gwAddr, gws, *fast)
	}()

	printSummary := func(label string) {
		var gwDC uint64
		for _, gw := range gws {
			gwDC += gw.unexpectedDC.Load()
		}
		fmt.Printf("[%s] reqs=%d ok=%d exc0B=%d other_err=%d client_timeout=%d reconnect=%d cross_table_err=%d gw_unexpected_dc=%d\n",
			label, st.reqs.Load(), st.ok.Load(), st.exc0B.Load(), st.otherErr.Load(),
			st.timeouts.Load(), st.reconnects.Load(), st.crossErr.Load(), gwDC)
	}

	ticker := time.NewTicker(*summaryEvery)
	defer ticker.Stop()
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-ticker.C:
			printSummary("SUMMARY")
		}
	}

	wg.Wait()
	printSummary("FINAL")

	var totalUnexpectedDC uint64
	for _, gw := range gws {
		totalUnexpectedDC += gw.unexpectedDC.Load()
	}
	if st.crossErr.Load() > 0 || totalUnexpectedDC > 0 {
		os.Exit(1)
	}
}

func buildSimGateways(ports []int) []*simGateway {
	gws := make([]*simGateway, 3)
	for g := 0; g < 3; g++ {
		gw := &simGateway{
			name:   fmt.Sprintf("gw%d", g+1),
			id:     [4]byte{0x00, 0x00, 0x00, byte(g + 1)},
			port:   ports[g],
			byNode: make(map[[4]byte]*simMeter, 50),
		}
		for u := 1; u <= 50; u++ {
			nid := [4]byte{0x00, 0x20, byte(g + 1), byte(u)}
			m := &simMeter{
				unitID: byte(u),
				nodeID: nid,
			}
			gw.meters = append(gw.meters, m)
			gw.byNode[nid] = m
		}
		gws[g] = gw
	}
	return gws
}

func writeRoutesCSV(path string, gws []*simGateway) error {
	var b strings.Builder
	b.WriteString("gateway_name,gateway_id,gateway_port,unit_id,node_name,node_id,meter_addr,enabled\n")
	for _, gw := range gws {
		for _, m := range gw.meters {
			fmt.Fprintf(&b, "%s,%X,%d,%d,meter-%d-%02d,%X,1,1\n",
				gw.name, gw.id[:], gw.port, m.unitID, gw.id[3], m.unitID, m.nodeID[:])
		}
	}
	return os.WriteFile(path, []byte(b.String()), 0644)
}

func runSimGateway(ctx context.Context, addr string, gw *simGateway, fast bool) {
	rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(gw.id[3])*101))
	for {
		if ctx.Err() != nil {
			return
		}
		conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err != nil {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		if _, err := conn.Write(gw.id[:]); err != nil {
			_ = conn.Close()
			continue
		}
		gw.connMu.Lock()
		gw.activeConn = conn
		gw.connMu.Unlock()

		expectedClose := false
		buf := make([]byte, 12)
		for {
			if ctx.Err() != nil {
				expectedClose = true
				break
			}
			_ = conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
			_, err := io.ReadFull(conn, buf)
			if err != nil {
				if ne, ok := err.(net.Error); ok && ne.Timeout() {
					continue
				}
				break
			}

			var nodeID [4]byte
			copy(nodeID[:], buf[:4])
			meter, ok := gw.byNode[nodeID]
			if !ok || meter.offline.Load() {
				continue
			}

			qty := binary.BigEndian.Uint16(buf[8:10])
			seq := uint16(meter.seq.Add(1))
			rtu := buildSimRTU(1, qty, uint16(meter.unitID), seq, nodeID)
			respondMeter(conn, nodeID, rtu, rng, fast)
		}

		gw.connMu.Lock()
		isReplaced := gw.activeConn != conn
		if gw.activeConn == conn {
			gw.activeConn = nil
		}
		gw.connMu.Unlock()
		_ = conn.Close()

		if !expectedClose && !isReplaced && ctx.Err() == nil {
			gw.unexpectedDC.Add(1)
		}
	}
}

func runSimClient(ctx context.Context, gw *simGateway, st *simStats, fast bool) {
	addr := fmt.Sprintf("127.0.0.1:%d", gw.port)
	lastSeq := make(map[byte]uint16)
	var txID uint16
	idx := 0

	var conn net.Conn
	defer func() {
		if conn != nil {
			_ = conn.Close()
		}
	}()

	for ctx.Err() == nil {
		if conn == nil {
			c, err := net.DialTimeout("tcp", addr, time.Second)
			if err != nil {
				time.Sleep(100 * time.Millisecond)
				continue
			}
			conn = c
			st.reconnects.Add(1)
		}

		meter := gw.meters[idx%len(gw.meters)]
		idx++
		txID++
		const qty = 29

		req := make([]byte, 12)
		binary.BigEndian.PutUint16(req[0:2], txID)
		binary.BigEndian.PutUint16(req[2:4], 0)
		binary.BigEndian.PutUint16(req[4:6], 6)
		req[6] = meter.unitID
		req[7] = 0x03
		binary.BigEndian.PutUint16(req[8:10], 0)
		binary.BigEndian.PutUint16(req[10:12], qty)

		st.reqs.Add(1)
		_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
		if _, err := conn.Write(req); err != nil {
			_ = conn.Close()
			conn = nil
			continue
		}

		timeout := 3 * time.Second
		if fast {
			timeout = 400 * time.Millisecond
		}
		_ = conn.SetReadDeadline(time.Now().Add(timeout))
		hdr := make([]byte, 6)
		if _, err := io.ReadFull(conn, hdr); err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				// Simulate real SCADA keeping TCP open while skipping to next UnitID.
				st.timeouts.Add(1)
				continue
			}
			_ = conn.Close()
			conn = nil
			continue
		}
		respTx := binary.BigEndian.Uint16(hdr[0:2])
		bodyLen := int(binary.BigEndian.Uint16(hdr[4:6]))
		body := make([]byte, bodyLen)
		if _, err := io.ReadFull(conn, body); err != nil {
			_ = conn.Close()
			conn = nil
			continue
		}
		if respTx != txID {
			// Skip stale response left by prior client-side timeout; never misread as current table.
			continue
		}
		if body[1] == 0x83 {
			if body[2] == 0x0B {
				st.exc0B.Add(1)
			} else {
				st.otherErr.Add(1)
			}
			continue
		}
		if body[0] != meter.unitID || body[1] != 0x03 || len(body) != 3+qty*2 {
			st.crossErr.Add(1)
			fmt.Printf("CROSS-ERR gw=%s want_unit=%d got=%X\n", gw.name, meter.unitID, body)
			continue
		}
		gotUnit := binary.BigEndian.Uint16(body[3:5])
		gotSeq := binary.BigEndian.Uint16(body[5:7])
		if gotUnit != uint16(meter.unitID) || gotSeq <= lastSeq[meter.unitID] {
			st.crossErr.Add(1)
			fmt.Printf("SENTINEL-ERR gw=%s unit=%d gotUnit=%d gotSeq=%d prevSeq=%d\n",
				gw.name, meter.unitID, gotUnit, gotSeq, lastSeq[meter.unitID])
			continue
		}
		if qty > 2 {
			wantTail := make([]byte, int(qty-2)*2)
			fillSimPayload(wantTail, meter.nodeID, gotUnit, gotSeq)
			gotTail := body[7:]
			if len(gotTail) != len(wantTail) || !bytes.Equal(gotTail, wantTail) {
				st.crossErr.Add(1)
				fmt.Printf("DATA-ERR gw=%s unit=%d seq=%d\n", gw.name, meter.unitID, gotSeq)
				continue
			}
		}
		lastSeq[meter.unitID] = gotSeq
		st.ok.Add(1)
	}
}

func runFaultInjector(ctx context.Context, gwAddr string, gws []*simGateway, fast bool) {
	interval := 8 * time.Second
	if fast {
		interval = 1200 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	tick := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tick++
			switch tick % 3 {
			case 0:
				// Unknown gateway ID probe
				if c, err := net.DialTimeout("tcp", gwAddr, time.Second); err == nil {
					_, _ = c.Write([]byte{0xFF, 0xEE, 0xDD, 0xCC})
					_ = c.Close()
				}
			case 1:
				// Toggle one meter offline then recover
				m := gws[tick%len(gws)].meters[tick%50]
				m.offline.Store(true)
				go func(mt *simMeter) {
					time.Sleep(interval / 2)
					mt.offline.Store(false)
				}(m)
			case 2:
				// Duplicate gateway_id replace test
				gw := gws[tick%len(gws)]
				c, err := net.DialTimeout("tcp", gwAddr, time.Second)
				if err != nil {
					continue
				}
				gw.connMu.Lock()
				gw.activeConn = c
				gw.connMu.Unlock()
				gw.replaces.Add(1)
				_, _ = c.Write(gw.id[:])
				go func(g *simGateway, conn net.Conn) {
					buf := make([]byte, 12)
					for ctx.Err() == nil {
						_ = conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
						if _, err := io.ReadFull(conn, buf); err != nil {
							if ne, ok := err.(net.Error); ok && ne.Timeout() {
								continue
							}
							return
						}
						var nid [4]byte
						copy(nid[:], buf[:4])
						if m, ok := g.byNode[nid]; ok && !m.offline.Load() {
							qty := binary.BigEndian.Uint16(buf[8:10])
							seq := uint16(m.seq.Add(1))
							rtu := buildSimRTU(1, qty, uint16(m.unitID), seq, nid)
							_, _ = conn.Write(append(append([]byte(nil), nid[:]...), rtu...))
						}
					}
				}(gw, c)
			}
		}
	}
}

func respondMeter(conn net.Conn, nodeID [4]byte, rtu []byte, rng *rand.Rand, fast bool) {
	scale := func(d time.Duration) time.Duration {
		if fast {
			return d / 15
		}
		return d
	}

	roll := rng.Float64()
	switch {
	case roll < 0.068:
		time.Sleep(scale(time.Duration(100+rng.Intn(180)) * time.Millisecond))
		cut := 1 + rng.Intn(len(rtu)-2)
		parts := [][]byte{rtu[:cut], rtu[cut:]}
		if rng.Float64() < 0.3 && len(rtu) > 10 {
			c1 := 1 + rng.Intn(len(rtu)/2)
			c2 := c1 + 1 + rng.Intn(len(rtu)-c1-1)
			parts = [][]byte{rtu[:c1], rtu[c1:c2], rtu[c2:]}
		}
		for i, p := range parts {
			seg := append(append([]byte(nil), nodeID[:]...), p...)
			if _, err := conn.Write(seg); err != nil {
				break
			}
			if i < len(parts)-1 {
				time.Sleep(scale(time.Duration(30+rng.Intn(380)) * time.Millisecond))
			}
		}
	case roll < 0.09:
		time.Sleep(scale(120 * time.Millisecond))
		glued := make([]byte, 0, len(rtu)+8)
		glued = append(glued, nodeID[:]...)
		glued = append(glued, rtu[:3]...)
		glued = append(glued, nodeID[:]...)
		glued = append(glued, rtu[3:]...)
		_, _ = conn.Write(glued)
	case roll < 0.11:
		_, _ = conn.Write([]byte("\r\nERR-1\r\n"))
		bad := append([]byte(nil), rtu...)
		bad[len(bad)-1] ^= 0xFF
		_, _ = conn.Write(append(append([]byte(nil), nodeID[:]...), bad...))
	case roll < 0.125:
		_, _ = conn.Write(append(append([]byte(nil), nodeID[:]...), rtu[:8]...))
		go func(c net.Conn, nid [4]byte, tail []byte) {
			time.Sleep(scale(1650 * time.Millisecond))
			_, _ = c.Write(append(append([]byte(nil), nid[:]...), tail...))
		}(conn, nodeID, rtu[8:])
	default:
		time.Sleep(scale(time.Duration(538+rng.Intn(202)) * time.Millisecond))
		_, _ = conn.Write(append(append([]byte(nil), nodeID[:]...), rtu...))
	}
}

func buildSimRTU(addr byte, qty, unitSentinel, seq uint16, nodeID [4]byte) []byte {
	bc := int(qty) * 2
	frame := make([]byte, 3+bc)
	frame[0] = addr
	frame[1] = 0x03
	frame[2] = byte(bc)
	binary.BigEndian.PutUint16(frame[3:5], unitSentinel)
	if qty >= 2 {
		binary.BigEndian.PutUint16(frame[5:7], seq)
	}
	if qty > 2 {
		fillSimPayload(frame[7:], nodeID, unitSentinel, seq)
	}
	crc := simCRC16(frame)
	return append(frame, byte(crc), byte(crc>>8))
}

// fillSimPayload deterministically fills reg[2..qty-1] with pseudo-random bytes
// covering 0x00..0xFF, and embeds nodeID inside ~5% of payloads to verify zero false-stripping.
func fillSimPayload(dst []byte, nodeID [4]byte, unitSentinel, seq uint16) {
	state := uint64(unitSentinel)<<32 | uint64(seq)<<16 | uint64(binary.BigEndian.Uint32(nodeID[:]))
	if state == 0 {
		state = 0x9E3779B97F4A7C15
	}
	next := func() uint64 {
		state += 0x9E3779B97F4A7C15
		z := state
		z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
		z = (z ^ (z >> 27)) * 0x94D049BB133111EB
		return z ^ (z >> 31)
	}
	for i := range dst {
		dst[i] = byte(next())
	}
	if seq%20 == 0 && len(dst) >= 4 {
		pos := int(next() % uint64(len(dst)-3))
		copy(dst[pos:pos+4], nodeID[:])
	}
}

func simCRC16(data []byte) uint16 {
	var crc uint16 = 0xFFFF
	for _, b := range data {
		crc ^= uint16(b)
		for i := 0; i < 8; i++ {
			if crc&1 != 0 {
				crc = (crc >> 1) ^ 0xA001
			} else {
				crc >>= 1
			}
		}
	}
	return crc
}
