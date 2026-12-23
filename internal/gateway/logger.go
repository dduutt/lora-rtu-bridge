package gateway

import (
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"lora-rtu-bridge/internal/config"
)

var cstZone = time.FixedZone("CST", 8*3600)

// Logger writes CST+8 single-line event logs to stdout (or a custom writer in tests).
type Logger struct {
	dev bool
	mu  sync.Mutex
	out io.Writer
}

func NewLogger(mode string) *Logger {
	return &Logger{dev: mode == "dev", out: os.Stdout}
}

func NewDiscardLogger() *Logger {
	return &Logger{out: io.Discard}
}

func (l *Logger) logf(level, format string, args ...any) {
	if l == nil {
		return
	}
	ts := time.Now().In(cstZone).Format("2006-01-02 15:04:05.000")
	msg := fmt.Sprintf(format, args...)
	l.mu.Lock()
	defer l.mu.Unlock()
	_, _ = fmt.Fprintf(l.out, "%s [%s] %s\n", ts, level, msg)
}

func (l *Logger) Info(format string, args ...any) { l.logf("INFO", format, args...) }
func (l *Logger) Warn(format string, args ...any) { l.logf("WARN", format, args...) }

func (l *Logger) Devf(format string, args ...any) {
	if l != nil && l.dev {
		l.logf("DEV", format, args...)
	}
}

func GWTag(name string, id [4]byte) string {
	return fmt.Sprintf("gateway=%s[%X]", name, id[:])
}

func routeTag(gwName string, gwID [4]byte, r config.Route) string {
	return fmt.Sprintf("gateway=%s[%X] unit=%d node=%s[%X]", gwName, gwID[:], r.UnitID, r.NodeName, r.NodeID[:])
}
