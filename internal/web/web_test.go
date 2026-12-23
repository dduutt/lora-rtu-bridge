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

func setupTestServer(t *testing.T, password string, onRestart func()) (*Server, string) {
	t.Helper()
	dir := t.TempDir()
	routesPath := filepath.Join(dir, "routes.csv")
	initial := "gateway_name,gateway_id,gateway_port,unit_id,node_name,node_id,meter_addr,enabled\n" +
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
		Password:     password,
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

func TestWebAuth(t *testing.T) {
	srv, _ := setupTestServer(t, "secret", nil)
	h := srv.Handler()

	req := httptest.NewRequest("GET", "/api/status", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without auth, got %d", rec.Code)
	}

	req2 := httptest.NewRequest("GET", "/api/status", nil)
	req2.SetBasicAuth("admin", "secret")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("expected 200 with auth, got %d", rec2.Code)
	}
}

func TestWebGetIncludesDisabledAndIndex(t *testing.T) {
	srv, _ := setupTestServer(t, "", nil)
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
	srv, routesPath := setupTestServer(t, "", func() { restarted.Store(true) })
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
	badWeb := doJSON(t, h, "POST", "/api/routes/validate", routesPayload{Rows: webConflict})
	if badWeb.Code != http.StatusBadRequest || !strings.Contains(badWeb.Body.String(), "web_listen") {
		t.Fatalf("expected web port conflict rejection, got %d %s", badWeb.Code, badWeb.Body.String())
	}

	// Valid save + backup + restart callback
	goodRows := []config.RouteRow{
		{GatewayName: "gw1", GatewayID: "060833b5", GatewayPort: 15001, UnitID: 1, NodeName: "m1-new", NodeID: "00209713", MeterAddr: 1, Enabled: true},
		{GatewayName: "gw1", GatewayID: "060833b5", GatewayPort: 15001, UnitID: 2, NodeName: "m2", NodeID: "00209714", MeterAddr: 1, Enabled: true},
	}
	okRec := doJSON(t, h, "POST", "/api/routes/save", routesPayload{Rows: goodRows, Restart: true})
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

	// Export returns saved content
	exp := httptest.NewRecorder()
	h.ServeHTTP(exp, httptest.NewRequest("GET", "/api/routes/export", nil))
	if exp.Code != http.StatusOK || !strings.Contains(exp.Body.String(), "m1-new") {
		t.Fatalf("unexpected export: %d %s", exp.Code, exp.Body.String())
	}
}

func TestWebImportMergeAndReplace(t *testing.T) {
	srv, _ := setupTestServer(t, "", nil)
	h := srv.Handler()

	// Tab-separated (Excel copy-paste) without header, merge mode updates unit=1 and appends unit=3
	tsv := "gw1\t060833B5\t15001\t1\tm1-upd\t00209713\t1\t1\n" +
		"gw1\t060833B5\t15001\t3\tm3\t00209715\t1\t1\n"
	rec := doJSON(t, h, "POST", "/api/routes/import", importPayload{Text: tsv, Mode: "merge"})
	if rec.Code != http.StatusOK {
		t.Fatalf("merge import failed: %d %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Imported int               `json:"imported"`
		Total    int               `json:"total"`
		Rows     []config.RouteRow `json:"rows"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Imported != 2 || resp.Total != 3 || resp.Rows[0].NodeName != "m1-upd" {
		t.Fatalf("unexpected merge result: %+v", resp)
	}

	// Replace mode with comma-separated text and header
	csvText := "gateway_name,gateway_id,gateway_port,unit_id,node_name,node_id,meter_addr,enabled\n" +
		"gw2,00000002,15002,1,only,00209721,1,1\n"
	rec2 := doJSON(t, h, "POST", "/api/routes/import", importPayload{Text: csvText, Mode: "replace"})
	if rec2.Code != http.StatusOK {
		t.Fatalf("replace import failed: %d %s", rec2.Code, rec2.Body.String())
	}
	var resp2 struct {
		Total int `json:"total"`
	}
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatal(err)
	}
	if resp2.Total != 1 {
		t.Fatalf("expected 1 row after replace, got %d", resp2.Total)
	}
}
