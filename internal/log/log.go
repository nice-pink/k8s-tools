// Package log is a thin wrapper around github.com/nice-pink/NiceLog/log that
// provides structured key-value logging helpers matching the spec's log-event
// table.  All other packages import this wrapper so NiceLog internals stay
// isolated here.
package log

import (
	"os"

	nicelog "github.com/nice-pink/NiceLog/log"
)

// SetLevel configures the global NiceLog level from a string flag value.
// Accepted values: debug | info | warn | error (case-insensitive).
func SetLevel(level string) {
	switch level {
	case "debug":
		nicelog.SetLogLevelDebug()
	case "warn":
		nicelog.SetLogLevelWarn()
	case "error":
		nicelog.SetLogLevelError()
	default: // "info" and anything unrecognised
		nicelog.SetLogLevelInfo()
	}
}

// Info logs at INFO level with a message and optional structured data map.
func Info(msg string, data ...map[string]any) {
	if len(data) > 0 {
		nicelog.InfoD(data[0], msg)
		return
	}
	nicelog.Info(msg)
}

// Warn logs at WARN level.
func Warn(msg string, data ...map[string]any) {
	if len(data) > 0 {
		nicelog.WarnD(data[0], msg)
		return
	}
	nicelog.Warn(msg)
}

// Error logs at ERROR level.
func Error(msg string, data ...map[string]any) {
	if len(data) > 0 {
		nicelog.ErrorD(data[0], msg)
		return
	}
	nicelog.Error(msg)
}

// Fatal logs at CRITICAL level then exits non-zero.
// Used only for startup validation failures.
func Fatal(msg string, data ...map[string]any) {
	if len(data) > 0 {
		nicelog.CriticalD(data[0], msg)
	} else {
		nicelog.Critical(msg)
	}
	os.Exit(1)
}

// Debug logs at DEBUG level.
func Debug(msg string, data ...map[string]any) {
	if len(data) > 0 {
		nicelog.DebugD(data[0], msg)
		return
	}
	nicelog.Debug(msg)
}
