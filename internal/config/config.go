package config

import (
	"bytes"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	DefaultConfigPath   = "config/config.yaml"
	DefaultRoutesPath   = "config/routes.csv"
	RegisterTimeout     = 5 * time.Second
	GatewayWriteTimeout = 1 * time.Second
	ClientWriteTimeout  = 30 * time.Second
	GatewayKeepAlive    = 30 * time.Second
	MaxQueueWait        = 2 * time.Second
	RawBufLimit         = 512

	minPort    = 1
	maxPort    = 65535
	minSlaveID = 1
	maxSlaveID = 247
)

type Config struct {
	Mode                 string        `yaml:"mode"`
	GatewayListen        string        `yaml:"gateway_listen"`
	MaxClientsPerGateway int           `yaml:"max_clients_per_gateway"`
	QueueSize            int           `yaml:"queue_size"`
	ResponseTimeout      time.Duration `yaml:"response_timeout"`
	DrainWindow          time.Duration `yaml:"drain_window"`
	InterRequestGap      time.Duration `yaml:"inter_request_gap"`
	ClientReadTimeout    time.Duration `yaml:"client_read_timeout"`
	WebListen            string        `yaml:"web_listen"`
	WebPassword          string        `yaml:"web_password"`
}

// RouteRow represents one raw CSV row (including disabled rows) for Web editing.
type RouteRow struct {
	GatewayName string `json:"gateway_name"`
	GatewayID   string `json:"gateway_id"`
	GatewayPort int    `json:"gateway_port"`
	UnitID      int    `json:"unit_id"`
	NodeName    string `json:"node_name"`
	NodeID      string `json:"node_id"`
	MeterAddr   int    `json:"meter_addr"`
	Enabled     bool   `json:"enabled"`
}

type Route struct {
	UnitID    byte
	NodeName  string
	NodeID    [4]byte
	MeterAddr byte
}

type GatewayConfig struct {
	Name   string
	ID     [4]byte
	Port   int
	Routes map[byte]Route // only enabled routes
}

// LoadConfig reads and strictly validates config.yaml.
func LoadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config %s: %w", path, err)
	}
	return ParseConfig(data)
}

func ParseConfig(data []byte) (Config, error) {
	cfg := Config{
		Mode:                 "prod",
		GatewayListen:        ":15000",
		MaxClientsPerGateway: 2,
		QueueSize:            4,
		ResponseTimeout:      1500 * time.Millisecond,
		DrainWindow:          500 * time.Millisecond,
		InterRequestGap:      50 * time.Millisecond,
		ClientReadTimeout:    5 * time.Minute,
	}

	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("parse config yaml: %w", err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return Config{}, errors.New("config yaml contains trailing document")
	}

	cfg.Mode = strings.TrimSpace(cfg.Mode)
	if cfg.Mode != "prod" && cfg.Mode != "dev" {
		return Config{}, fmt.Errorf("invalid mode %q (must be prod or dev)", cfg.Mode)
	}
	if _, err := ParseListenPort(cfg.GatewayListen); err != nil {
		return Config{}, fmt.Errorf("invalid gateway_listen %q: %w", cfg.GatewayListen, err)
	}
	if cfg.MaxClientsPerGateway < 1 {
		return Config{}, fmt.Errorf("max_clients_per_gateway must be >= 1, got %d", cfg.MaxClientsPerGateway)
	}
	if cfg.QueueSize < 1 {
		return Config{}, fmt.Errorf("queue_size must be >= 1, got %d", cfg.QueueSize)
	}
	if cfg.ResponseTimeout <= 0 {
		return Config{}, fmt.Errorf("response_timeout must be > 0, got %s", cfg.ResponseTimeout)
	}
	if cfg.DrainWindow < 0 {
		return Config{}, fmt.Errorf("drain_window must be >= 0, got %s", cfg.DrainWindow)
	}
	if cfg.InterRequestGap < 0 {
		return Config{}, fmt.Errorf("inter_request_gap must be >= 0, got %s", cfg.InterRequestGap)
	}
	if cfg.ClientReadTimeout <= 0 {
		return Config{}, fmt.Errorf("client_read_timeout must be > 0, got %s", cfg.ClientReadTimeout)
	}
	cfg.WebListen = strings.TrimSpace(cfg.WebListen)
	if cfg.WebListen != "" {
		webPort, err := ParseListenPort(cfg.WebListen)
		if err != nil {
			return Config{}, fmt.Errorf("invalid web_listen %q: %w", cfg.WebListen, err)
		}
		gwPort, _ := ParseListenPort(cfg.GatewayListen)
		if webPort == gwPort {
			return Config{}, fmt.Errorf("web_listen port %d conflicts with gateway_listen port", webPort)
		}
	}
	return cfg, nil
}

func ParseListenPort(addr string) (int, error) {
	_, portStr, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		return 0, err
	}
	p, err := strconv.Atoi(portStr)
	if err != nil || p < minPort || p > maxPort {
		return 0, fmt.Errorf("port out of range: %q", portStr)
	}
	return p, nil
}

type rawRoute struct {
	gwName    string
	gwID      [4]byte
	gwPort    int
	unitID    byte
	nodeName  string
	nodeID    [4]byte
	meterAddr byte
	enabled   bool
}

func parseRouteRow(rec []string, lineNo, gwListenPort int) (rawRoute, error) {
	if len(rec) != len(expectedCSVHeader) {
		return rawRoute{}, fmt.Errorf("routes line %d: expected %d columns, got %d", lineNo, len(expectedCSVHeader), len(rec))
	}
	gwName := strings.TrimSpace(rec[0])
	if gwName == "" {
		return rawRoute{}, fmt.Errorf("routes line %d: gateway_name is empty", lineNo)
	}
	gwID, err := parseHex4(rec[1])
	if err != nil {
		return rawRoute{}, fmt.Errorf("routes line %d: gateway_id: %w", lineNo, err)
	}
	gwPort, err := strconv.Atoi(strings.TrimSpace(rec[2]))
	if err != nil || gwPort < minPort || gwPort > maxPort {
		return rawRoute{}, fmt.Errorf("routes line %d: invalid gateway_port %q", lineNo, rec[2])
	}
	if gwPort == gwListenPort {
		return rawRoute{}, fmt.Errorf("routes line %d: gateway_port %d conflicts with gateway_listen port", lineNo, gwPort)
	}
	uid, err := strconv.Atoi(strings.TrimSpace(rec[3]))
	if err != nil || uid < minSlaveID || uid > maxSlaveID {
		return rawRoute{}, fmt.Errorf("routes line %d: invalid unit_id %q (must be 1-247)", lineNo, rec[3])
	}
	nodeName := strings.TrimSpace(rec[4])
	if nodeName == "" {
		return rawRoute{}, fmt.Errorf("routes line %d: node_name is empty", lineNo)
	}
	nodeID, err := parseHex4(rec[5])
	if err != nil {
		return rawRoute{}, fmt.Errorf("routes line %d: node_id: %w", lineNo, err)
	}
	meterAddr := 1
	if rawAddr := strings.TrimSpace(rec[6]); rawAddr != "" {
		meterAddr, err = strconv.Atoi(rawAddr)
		if err != nil || meterAddr < minSlaveID || meterAddr > maxSlaveID {
			return rawRoute{}, fmt.Errorf("routes line %d: invalid meter_addr %q (must be 1-247)", lineNo, rawAddr)
		}
	}
	enabledStr := strings.TrimSpace(rec[7])
	if enabledStr != "0" && enabledStr != "1" {
		return rawRoute{}, fmt.Errorf("routes line %d: invalid enabled %q (must be 0 or 1)", lineNo, enabledStr)
	}
	return rawRoute{
		gwName:    gwName,
		gwID:      gwID,
		gwPort:    gwPort,
		unitID:    byte(uid),
		nodeName:  nodeName,
		nodeID:    nodeID,
		meterAddr: byte(meterAddr),
		enabled:   enabledStr == "1",
	}, nil
}

var expectedCSVHeader = []string{
	"网关名称", "网关ID", "采集端口", "采集站号",
	"节点名称", "节点ID", "设备站号", "启用",
}

// CSVHeader returns a copy of the canonical Chinese CSV header columns.
func CSVHeader() []string {
	return append([]string(nil), expectedCSVHeader...)
}

// LoadRoutes reads and strictly validates routes.csv.
func LoadRoutes(path string, gwListenPort int) ([]*GatewayConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read routes %s: %w", path, err)
	}
	return ParseRoutes(data, gwListenPort)
}

func parseHex4(s string) ([4]byte, error) {
	var out [4]byte
	// Also strip Excel text formula wrapping like ="00200101".
	s = strings.Trim(s, "=\" \t\r\n")
	if len(s) != 8 {
		return out, fmt.Errorf("expected 8 hex chars, got %q", s)
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return out, fmt.Errorf("invalid hex %q: %w", s, err)
	}
	copy(out[:], b)
	return out, nil
}

// LoadRouteRows reads all rows (including disabled entries) from routes.csv.
func LoadRouteRows(path string, gwListenPort int) ([]RouteRow, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read routes %s: %w", path, err)
	}
	return ParseRouteRows(data, gwListenPort)
}

// ParseRouteRows validates CSV data and returns all rows (enabled and disabled).
func ParseRouteRows(data []byte, gwListenPort int) ([]RouteRow, error) {
	_, rows, err := parseRoutesInternal(data, gwListenPort)
	return rows, err
}

// FormatRoutesCSV serializes RouteRow entries into normalized UTF-8 BOM CSV bytes
// so Excel opens Chinese headers and names cleanly.
func FormatRoutesCSV(rows []RouteRow) []byte {
	return formatRoutesCSV(rows, false)
}

// FormatRoutesCSVForExcel wraps 8-char hex IDs as ="00200101" with UTF-8 BOM so
// Windows Excel preserves leading zeros and hex IDs containing 'E'.
func FormatRoutesCSVForExcel(rows []RouteRow) []byte {
	return formatRoutesCSV(rows, true)
}

func formatRoutesCSV(rows []RouteRow, excelQuoteIDs bool) []byte {
	var buf bytes.Buffer
	buf.Write([]byte{0xEF, 0xBB, 0xBF})
	w := csv.NewWriter(&buf)
	_ = w.Write(expectedCSVHeader)
	for _, row := range rows {
		enabled := "0"
		if row.Enabled {
			enabled = "1"
		}
		meterAddr := row.MeterAddr
		if meterAddr == 0 {
			meterAddr = 1
		}
		gwID := strings.ToUpper(strings.TrimSpace(row.GatewayID))
		nodeID := strings.ToUpper(strings.TrimSpace(row.NodeID))
		if excelQuoteIDs {
			gwID = fmt.Sprintf(`="%s"`, gwID)
			nodeID = fmt.Sprintf(`="%s"`, nodeID)
		}
		_ = w.Write([]string{
			strings.TrimSpace(row.GatewayName),
			gwID,
			strconv.Itoa(row.GatewayPort),
			strconv.Itoa(row.UnitID),
			strings.TrimSpace(row.NodeName),
			nodeID,
			strconv.Itoa(meterAddr),
			enabled,
		})
	}
	w.Flush()
	return buf.Bytes()
}

func ParseRoutes(data []byte, gwListenPort int) ([]*GatewayConfig, error) {
	gws, _, err := parseRoutesInternal(data, gwListenPort)
	return gws, err
}

func parseRoutesInternal(data []byte, gwListenPort int) ([]*GatewayConfig, []RouteRow, error) {
	data = bytes.TrimPrefix(data, []byte{0xEF, 0xBB, 0xBF}) // strip UTF-8 BOM
	r := csv.NewReader(bytes.NewReader(data))
	r.FieldsPerRecord = -1
	r.TrimLeadingSpace = true

	records, err := r.ReadAll()
	if err != nil {
		return nil, nil, fmt.Errorf("parse routes csv: %w", err)
	}
	if len(records) == 0 {
		return nil, nil, errors.New("routes csv is empty")
	}

	header := records[0]
	if len(header) != len(expectedCSVHeader) {
		return nil, nil, fmt.Errorf("routes csv header must have %d columns, got %d", len(expectedCSVHeader), len(header))
	}
	for i, want := range expectedCSVHeader {
		if strings.TrimSpace(header[i]) != want {
			return nil, nil, fmt.Errorf("routes csv header column %d must be %q, got %q", i+1, want, header[i])
		}
	}

	gwByID := make(map[[4]byte]*GatewayConfig)
	gwIDByPort := make(map[int][4]byte)
	seenUnits := make(map[[4]byte]map[byte]struct{})
	seenNodeID := make(map[[4]byte]string)
	var order []*GatewayConfig
	var rows []RouteRow

	for i, rec := range records[1:] {
		lineNo := i + 2
		if len(rec) == 0 || (len(rec) == 1 && strings.TrimSpace(rec[0]) == "") {
			continue
		}
		if strings.HasPrefix(strings.TrimSpace(rec[0]), "#") {
			continue
		}
		row, err := parseRouteRow(rec, lineNo, gwListenPort)
		if err != nil {
			return nil, nil, err
		}

		if existingID, ok := gwIDByPort[row.gwPort]; ok && existingID != row.gwID {
			return nil, nil, fmt.Errorf("routes line %d: gateway_port %d already used by gateway %X", lineNo, row.gwPort, existingID[:])
		}
		gw, exists := gwByID[row.gwID]
		if exists {
			if gw.Name != row.gwName || gw.Port != row.gwPort {
				return nil, nil, fmt.Errorf("routes line %d: gateway %X inconsistent name/port (want %s/%d, got %s/%d)",
					lineNo, row.gwID[:], gw.Name, gw.Port, row.gwName, row.gwPort)
			}
		} else {
			gw = &GatewayConfig{
				Name:   row.gwName,
				ID:     row.gwID,
				Port:   row.gwPort,
				Routes: make(map[byte]Route),
			}
			gwByID[row.gwID] = gw
			gwIDByPort[row.gwPort] = row.gwID
			seenUnits[row.gwID] = make(map[byte]struct{})
			order = append(order, gw)
		}

		if _, dup := seenUnits[row.gwID][row.unitID]; dup {
			return nil, nil, fmt.Errorf("routes line %d: duplicate unit_id %d in gateway %s[%X]", lineNo, row.unitID, row.gwName, row.gwID[:])
		}
		seenUnits[row.gwID][row.unitID] = struct{}{}

		if prev, dup := seenNodeID[row.nodeID]; dup {
			return nil, nil, fmt.Errorf("routes line %d: duplicate global node_id %X (already used by %s)", lineNo, row.nodeID[:], prev)
		}
		seenNodeID[row.nodeID] = fmt.Sprintf("%s/%s", row.gwName, row.nodeName)

		rows = append(rows, RouteRow{
			GatewayName: row.gwName,
			GatewayID:   fmt.Sprintf("%X", row.gwID[:]),
			GatewayPort: row.gwPort,
			UnitID:      int(row.unitID),
			NodeName:    row.nodeName,
			NodeID:      fmt.Sprintf("%X", row.nodeID[:]),
			MeterAddr:   int(row.meterAddr),
			Enabled:     row.enabled,
		})

		if row.enabled {
			gw.Routes[row.unitID] = Route{
				UnitID:    row.unitID,
				NodeName:  row.nodeName,
				NodeID:    row.nodeID,
				MeterAddr: row.meterAddr,
			}
		}
	}

	if len(order) == 0 {
		return nil, nil, errors.New("routes csv has no gateway entries")
	}
	return order, rows, nil
}
