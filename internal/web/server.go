// Package web provides a minimal, offline, standard-library-only Web UI
// for viewing, editing, batch-importing routes.csv, and triggering a graceful restart.
package web

import (
	"bytes"
	"crypto/subtle"
	_ "embed"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"lora-rtu-bridge/internal/config"
)

//go:embed index.html
var indexHTML []byte

const (
	maxBodyBytes = 2 << 20 // 2 MiB
	restartDelay = 300 * time.Millisecond
)

// GatewayStatus exposes live runtime info shown on the Web UI header.
type GatewayStatus struct {
	Name          string `json:"name"`
	ID            string `json:"id"`
	Port          int    `json:"port"`
	Online        bool   `json:"online"`
	EnabledMeters int    `json:"enabled_meters"`
}

type Options struct {
	RoutesPath   string
	Mode         string
	GWListenPort int
	WebPort      int
	Password     string
	StartedAt    time.Time
	StatusFunc   func() []GatewayStatus
	OnRestart    func()
}

type Server struct {
	opt         Options
	mu          sync.Mutex
	restartOnce sync.Once
	handler     http.Handler
}

func New(opt Options) *Server {
	if opt.StartedAt.IsZero() {
		opt.StartedAt = time.Now()
	}
	s := &Server{opt: opt}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.handleIndex)
	mux.HandleFunc("GET /api/status", s.handleStatus)
	mux.HandleFunc("GET /api/routes", s.handleGetRoutes)
	mux.HandleFunc("GET /api/routes/export", s.handleExport)
	mux.HandleFunc("POST /api/routes/import", s.handleImport)
	mux.HandleFunc("POST /api/routes/save", s.handleSave)

	s.handler = s.withAuth(mux)
	return s
}

func (s *Server) Handler() http.Handler { return s.handler }

func (s *Server) withAuth(next http.Handler) http.Handler {
	if s.opt.Password == "" {
		return next
	}
	want := []byte(s.opt.Password)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, pass, ok := r.BasicAuth()
		if !ok || subtle.ConstantTimeCompare([]byte(pass), want) != 1 {
			w.Header().Set("WWW-Authenticate", `Basic realm="lora-rtu-bridge"`)
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleIndex(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(indexHTML)
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	var gws []GatewayStatus
	if s.opt.StatusFunc != nil {
		gws = s.opt.StatusFunc()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"started_at":     s.opt.StartedAt.Format(time.RFC3339Nano),
		"mode":           s.opt.Mode,
		"gw_listen_port": s.opt.GWListenPort,
		"web_port":       s.opt.WebPort,
		"gateways":       gws,
	})
}

func (s *Server) handleGetRoutes(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()

	rows, err := config.LoadRouteRows(s.opt.RoutesPath, s.opt.GWListenPort)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"rows": rows})
}

func (s *Server) handleExport(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	rows, err := config.LoadRouteRows(s.opt.RoutesPath, s.opt.GWListenPort)
	s.mu.Unlock()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="routes.csv"`)
	_, _ = w.Write(config.FormatRoutesCSVForExcel(rows))
}

type routesPayload struct {
	Rows []config.RouteRow `json:"rows"`
}

func (s *Server) handleSave(w http.ResponseWriter, r *http.Request) {
	var p routesPayload
	if err := decodeJSON(w, r, &p); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	csvBytes := config.FormatRoutesCSV(p.Rows)
	rows, err := s.validateCSV(csvBytes)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}

	s.mu.Lock()
	err = atomicWriteWithBackup(s.opt.RoutesPath, config.FormatRoutesCSV(rows))
	s.mu.Unlock()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Sprintf("保存失败: %v", err))
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":         true,
		"count":      len(rows),
		"restarting": true,
		"started_at": s.opt.StartedAt.Format(time.RFC3339Nano),
	})
	s.triggerRestart()
}

type importPayload struct {
	Text string `json:"text"`
}

func (s *Server) handleImport(w http.ResponseWriter, r *http.Request) {
	var p importPayload
	if err := decodeJSON(w, r, &p); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	incomingCSV, err := normalizeImportText(p.Text)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	rows, err := s.validateCSV(incomingCSV)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":   true,
		"rows": rows,
	})
}

func (s *Server) triggerRestart() {
	if s.opt.OnRestart == nil {
		return
	}
	s.restartOnce.Do(func() {
		go func() {
			time.Sleep(restartDelay)
			s.opt.OnRestart()
		}()
	})
}

func (s *Server) validateCSV(data []byte) ([]config.RouteRow, error) {
	rows, err := config.ParseRouteRows(data, s.opt.GWListenPort)
	if err != nil {
		return nil, err
	}
	if s.opt.WebPort > 0 {
		for i, row := range rows {
			if row.GatewayPort == s.opt.WebPort {
				return nil, fmt.Errorf("routes line %d: gateway_port %d conflicts with web_listen port", i+2, row.GatewayPort)
			}
		}
	}
	return rows, nil
}

// normalizeImportText accepts comma- or tab-delimited text (e.g. Excel copy-paste)
// with or without a header line, and outputs canonical CSV bytes.
func normalizeImportText(text string) ([]byte, error) {
	text = strings.TrimPrefix(text, "\uFEFF")
	lines := strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n")

	var dataLines []string
	for _, raw := range lines {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		dataLines = append(dataLines, raw)
	}
	if len(dataLines) == 0 {
		return nil, errors.New("导入内容为空")
	}

	delim := ','
	if strings.Contains(dataLines[0], "\t") {
		delim = '\t'
	}

	r := csv.NewReader(strings.NewReader(strings.Join(dataLines, "\n")))
	r.Comma = delim
	r.FieldsPerRecord = -1
	r.TrimLeadingSpace = true
	records, err := r.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("解析导入文本失败: %w", err)
	}
	if len(records) == 0 {
		return nil, errors.New("导入内容为空")
	}

	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	header := config.CSVHeader()
	firstCol := strings.TrimSpace(records[0][0])
	if firstCol != header[0] {
		_ = w.Write(header)
	}
	for _, rec := range records {
		_ = w.Write(rec)
	}
	w.Flush()
	return buf.Bytes(), nil
}

func atomicWriteWithBackup(path string, data []byte) error {
	dir := filepath.Dir(path)
	if old, err := os.ReadFile(path); err == nil {
		bakPath := path + ".bak"
		if err := writeTempRename(dir, bakPath, old); err != nil {
			return fmt.Errorf("backup failed: %w", err)
		}
	}
	return writeTempRename(dir, path, data)
}

func writeTempRename(dir, target string, data []byte) error {
	tmp, err := os.CreateTemp(dir, ".routes.*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	_ = os.Chmod(tmpName, 0o644)
	if err := os.Rename(tmpName, target); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("无效请求体: %w", err)
	}
	return nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]any{"ok": false, "error": msg})
}
