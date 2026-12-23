package config

import (
	"strings"
	"testing"
)

func TestParseConfig(t *testing.T) {
	valid := []byte(`
mode: dev
gateway_listen: ":15000"
max_clients_per_gateway: 2
queue_size: 4
response_timeout: 1500ms
drain_window: 500ms
inter_request_gap: 50ms
client_read_timeout: 5m
`)
	cfg, err := ParseConfig(valid)
	if err != nil {
		t.Fatalf("expected valid config, got %v", err)
	}
	if cfg.Mode != "dev" || cfg.QueueSize != 4 || cfg.MaxClientsPerGateway != 2 || cfg.WebListen != ":15080" {
		t.Fatalf("unexpected parsed config: %+v", cfg)
	}

	cases := []struct {
		name string
		yaml string
	}{
		{"unknown field", "mode: prod\nfoo: bar\n"},
		{"invalid mode", "mode: test\n"},
		{"bad listen addr", "gateway_listen: \"notaport\"\n"},
		{"empty web listen", "web_listen: \"\"\n"},
		{"web conflicts gw listen", "gateway_listen: \":15000\"\nweb_listen: \":15000\"\n"},
		{"zero queue", "queue_size: 0\n"},
		{"zero max clients", "max_clients_per_gateway: 0\n"},
		{"zero response timeout", "response_timeout: 0s\n"},
		{"negative drain", "drain_window: -1ms\n"},
		{"negative gap", "inter_request_gap: -1ms\n"},
		{"zero client read timeout", "client_read_timeout: 0s\n"},
		{"trailing doc", "mode: prod\n---\nmode: dev\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParseConfig([]byte(tc.yaml)); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestParseRoutes(t *testing.T) {
	header := "网关名称,网关ID,采集端口,采集站号,节点名称,节点ID,设备站号,启用\n"

	valid := "\xEF\xBB\xBF" + header +
		"# comment\n" +
		"gw1,00000001,15001,1,m1,00209713,,1\n" +
		"gw1,00000001,15001,2,m2,00209714,2,0\n" +
		"gw2,00000002,15002,1,m3,00209721,1,1\n"
	gws, err := ParseRoutes([]byte(valid), 15000)
	if err != nil {
		t.Fatalf("expected valid routes, got %v", err)
	}
	if len(gws) != 2 {
		t.Fatalf("expected 2 gateways, got %d", len(gws))
	}
	if len(gws[0].Routes) != 1 {
		t.Fatalf("expected 1 enabled route on gw1, got %d", len(gws[0].Routes))
	}
	if gws[0].Routes[1].MeterAddr != 1 {
		t.Fatalf("expected empty meter_addr default 1, got %d", gws[0].Routes[1].MeterAddr)
	}

	emptyGws, emptyRows, err := parseRoutesInternal([]byte(header), 15000)
	if err != nil || len(emptyGws) != 0 || emptyRows == nil || len(emptyRows) != 0 {
		t.Fatalf("expected valid empty header-only csv, got gws=%v rows=%#v err=%v", emptyGws, emptyRows, err)
	}

	errCases := []struct {
		name string
		csv  string
		want string
	}{
		{"bad header", "a,b,c\n", "columns"},
		{"port conflicts listen", header + "gw1,00000001,15000,1,m1,00209713,1,1\n", "conflicts"},
		{"dup port across gw", header + "gw1,00000001,15001,1,m1,00209713,1,1\ngw2,00000002,15001,1,m2,00209714,1,1\n", "already used"},
		{"inconsistent gw name", header + "gw1,00000001,15001,1,m1,00209713,1,1\ngwX,00000001,15001,2,m2,00209714,1,1\n", "inconsistent"},
		{"inconsistent gw port", header + "gw1,00000001,15001,1,m1,00209713,1,1\ngw1,00000001,15002,2,m2,00209714,1,1\n", "inconsistent"},
		{"dup unit_id", header + "gw1,00000001,15001,1,m1,00209713,1,1\ngw1,00000001,15001,1,m2,00209714,1,1\n", "duplicate unit_id"},
		{"dup global node_id", header + "gw1,00000001,15001,1,m1,00209713,1,1\ngw2,00000002,15002,1,m2,00209713,1,0\n", "duplicate global node_id"},
		{"bad unit range", header + "gw1,00000001,15001,248,m1,00209713,1,1\n", "unit_id"},
		{"bad meter_addr", header + "gw1,00000001,15001,1,m1,00209713,0,1\n", "meter_addr"},
		{"bad enabled", header + "gw1,00000001,15001,1,m1,00209713,1,2\n", "enabled"},
		{"bad hex id", header + "gw1,0000001,15001,1,m1,00209713,1,1\n", "8 hex chars"},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseRoutes([]byte(tc.csv), 15000)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected error containing %q, got %v", tc.want, err)
			}
		})
	}
}
