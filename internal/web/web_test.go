package web

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"lora-rtu-bridge/internal/config"
)

func setupTestServer(t *testing.T, onRestart func()) (*Server, string) {
	t.Helper()
	dir := t.TempDir()
	routesPath := filepath.Join(dir, "routes.csv")
	initial := "网关名称,网关ID,采集端口,采集站号,节点名称,节点ID,设备站号,启用\n" +
		"gw1,060833B5,15001,1,m1,00209713,1,1\n" +
		"gw1,060833B5,15001,2,m2,00209714,1,0\n"
	if err := os.WriteFile(routesPath, []byte(initial), 0o644); err != nil {
		t.Fatal(err)
	}
	srv := New(Options{
		RoutesPath:   routesPath,
		Mode:         "prod",
		GWListenPort: 15000,
		WebPort:      15080,
		StartedAt:    time.Unix(1700000000, 0),
		StatusFunc: func() []GatewayStatus {
			return []GatewayStatus{{Name: "gw1", ID: "060833B5", Port: 15001, Online: true, EnabledMeters: 1}}
		},
		OnRestart: onRestart,
	})
	return srv, routesPath
}

func doJSON(t *testing.T, h http.Handler, method, target string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, target, &buf)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestWebMissingRoutesFile(t *testing.T) {
	routesPath := filepath.Join(t.TempDir(), "sub", "routes.csv")
	srv := New(Options{
		RoutesPath:   routesPath,
		Mode:         "prod",
		GWListenPort: 15000,
		WebPort:      15080,
		StartedAt:    time.Unix(1700000000, 0),
	})
	h := srv.Handler()

	rec := doJSON(t, h, "GET", "/api/routes", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"rows":[]`) {
		t.Fatalf("expected empty rows for missing file, got %d %s", rec.Code, rec.Body.String())
	}

	exp := httptest.NewRecorder()
	h.ServeHTTP(exp, httptest.NewRequest("GET", "/api/routes/export", nil))
	if exp.Code != http.StatusOK || !strings.Contains(exp.Body.String(), "网关名称") {
		t.Fatalf("expected header-only export for missing file, got %d %q", exp.Code, exp.Body.String())
	}

	saveRec := doJSON(t, h, "POST", "/api/routes/save", routesPayload{
		Rows: []config.RouteRow{{GatewayName: "gw1", GatewayID: "060833B5", GatewayPort: 15001, UnitID: 1, NodeName: "m1", NodeID: "00209713", MeterAddr: 1, Enabled: true}},
	})
	if saveRec.Code != http.StatusOK {
		t.Fatalf("expected first save to create routes.csv, got %d %s", saveRec.Code, saveRec.Body.String())
	}
	if _, err := os.Stat(routesPath); err != nil {
		t.Fatalf("expected routes.csv created: %v", err)
	}
	if _, err := os.Stat(routesPath + ".bak"); !os.IsNotExist(err) {
		t.Fatalf("expected no .bak file on first create, got err=%v", err)
	}
}

func TestWebGetIncludesDisabledAndIndex(t *testing.T) {
	srv, _ := setupTestServer(t, nil)
	h := srv.Handler()

	idx := httptest.NewRecorder()
	h.ServeHTTP(idx, httptest.NewRequest("GET", "/", nil))
	if idx.Code != http.StatusOK || !strings.Contains(idx.Body.String(), "lora-rtu-bridge") {
		t.Fatalf("unexpected index response: code=%d", idx.Code)
	}

	rec := doJSON(t, h, "GET", "/api/routes", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/routes failed: %d %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Rows []config.RouteRow `json:"rows"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Rows) != 2 || resp.Rows[1].Enabled {
		t.Fatalf("expected 2 rows with 2nd disabled, got %+v", resp.Rows)
	}
}

func TestWebValidateSaveBackupAndRestart(t *testing.T) {
	var restarted atomic.Bool
	srv, routesPath := setupTestServer(t, func() { restarted.Store(true) })
	h := srv.Handler()

	// Duplicate global node_id must fail
	dupRows := []config.RouteRow{
		{GatewayName: "gw1", GatewayID: "060833B5", GatewayPort: 15001, UnitID: 1, NodeName: "m1", NodeID: "00209713", MeterAddr: 1, Enabled: true},
		{GatewayName: "gw1", GatewayID: "060833B5", GatewayPort: 15001, UnitID: 2, NodeName: "m2", NodeID: "00209713", MeterAddr: 1, Enabled: true},
	}
	bad := doJSON(t, h, "POST", "/api/routes/save", routesPayload{Rows: dupRows})
	if bad.Code != http.StatusBadRequest || !strings.Contains(bad.Body.String(), "duplicate global node_id") {
		t.Fatalf("expected duplicate node_id rejection, got %d %s", bad.Code, bad.Body.String())
	}

	// Conflict with web port must fail
	webConflict := []config.RouteRow{
		{GatewayName: "gw1", GatewayID: "060833B5", GatewayPort: 15080, UnitID: 1, NodeName: "m1", NodeID: "00209713", MeterAddr: 1, Enabled: true},
	}
	badWeb := doJSON(t, h, "POST", "/api/routes/save", routesPayload{Rows: webConflict})
	if badWeb.Code != http.StatusBadRequest || !strings.Contains(badWeb.Body.String(), "web_listen") {
		t.Fatalf("expected web port conflict rejection, got %d %s", badWeb.Code, badWeb.Body.String())
	}

	// Valid save + backup + restart callback
	goodRows := []config.RouteRow{
		{GatewayName: "gw1", GatewayID: "060833b5", GatewayPort: 15001, UnitID: 1, NodeName: "m1-new", NodeID: "00209713", MeterAddr: 1, Enabled: true},
		{GatewayName: "gw1", GatewayID: "060833b5", GatewayPort: 15001, UnitID: 2, NodeName: "m2", NodeID: "00209714", MeterAddr: 1, Enabled: true},
	}
	okRec := doJSON(t, h, "POST", "/api/routes/save", routesPayload{Rows: goodRows})
	if okRec.Code != http.StatusOK {
		t.Fatalf("expected 200 save, got %d %s", okRec.Code, okRec.Body.String())
	}

	saved, err := os.ReadFile(routesPath)
	if err != nil || !strings.Contains(string(saved), "m1-new") {
		t.Fatalf("saved file missing update: err=%v body=%s", err, string(saved))
	}
	bak, err := os.ReadFile(routesPath + ".bak")
	if err != nil || !strings.Contains(string(bak), "m1,00209713") {
		t.Fatalf("backup file invalid: err=%v body=%s", err, string(bak))
	}

	deadline := time.Now().Add(time.Second)
	for !restarted.Load() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !restarted.Load() {
		t.Fatal("expected restart callback to fire")
	}

	// Export wraps hex IDs as RFC-4180 CSV formula ="..." with UTF-8 BOM to prevent Excel stripping leading zeros
	exp := httptest.NewRecorder()
	h.ServeHTTP(exp, httptest.NewRequest("GET", "/api/routes/export", nil))
	if exp.Code != http.StatusOK || !bytes.HasPrefix(exp.Body.Bytes(), []byte{0xEF, 0xBB, 0xBF}) ||
		!strings.Contains(exp.Body.String(), `"=""00209713"""`) || !strings.Contains(exp.Body.String(), `"=""060833B5"""`) {
		t.Fatalf("unexpected export: %d %q", exp.Code, exp.Body.String())
	}

	// Re-importing the exported CSV must parse cleanly (round-trip)
	reImp := doJSON(t, h, "POST", "/api/routes/import", importPayload{Text: exp.Body.String()})
	if reImp.Code != http.StatusOK {
		t.Fatalf("re-import exported CSV failed: %d %s", reImp.Code, reImp.Body.String())
	}
}

func TestWebImportReplaceAndErrorLine(t *testing.T) {
	srv, _ := setupTestServer(t, nil)
	h := srv.Handler()

	// Missing Chinese header (e.g. raw copy-paste / wrong CSV) must fail
	headerless := "gw1\t060833B5\t15001\t1\tm1-upd\t00209713\t1\t1\n"
	recBadHdr := doJSON(t, h, "POST", "/api/routes/import", importPayload{Text: headerless})
	if recBadHdr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for headerless/tsv import, got %d %s", recBadHdr.Code, recBadHdr.Body.String())
	}

	// Bad row returns line number error
	badCSV := "网关名称,网关ID,采集端口,采集站号,节点名称,节点ID,设备站号,启用\n" +
		"gw2,00000002,15002,1,ok,00209721,1,1\n" +
		"gw2,00000002,15002,2,bad,BADHEX,1,1\n"
	recBad := doJSON(t, h, "POST", "/api/routes/import", importPayload{Text: badCSV})
	if recBad.Code != http.StatusBadRequest || !strings.Contains(recBad.Body.String(), "line 3") {
		t.Fatalf("expected line 3 error, got %d %s", recBad.Code, recBad.Body.String())
	}

	// Valid comma-separated text with Chinese header replaces full table
	csvText := "网关名称,网关ID,采集端口,采集站号,节点名称,节点ID,设备站号,启用\n" +
		"gw2,00000002,15002,1,only,00209721,1,1\n"
	rec2 := doJSON(t, h, "POST", "/api/routes/import", importPayload{Text: csvText})
	if rec2.Code != http.StatusOK {
		t.Fatalf("csv replace import failed: %d %s", rec2.Code, rec2.Body.String())
	}
	var resp2 struct {
		Rows []config.RouteRow `json:"rows"`
	}
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatal(err)
	}
	if len(resp2.Rows) != 1 {
		t.Fatalf("expected 1 row after replace, got %d", len(resp2.Rows))
	}
}
