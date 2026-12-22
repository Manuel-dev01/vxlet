package controller

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	vklog "github.com/virtual-kubelet/virtual-kubelet/log"
)

// logger passes on what virtual-kubelet logs, which goes nowhere otherwise. It tells of every step at the
// level Info, so that counts as Debug here.
type logger struct{ to *slog.Logger }

func (l logger) say(level slog.Level, args []any) {
	if l.to.Enabled(context.Background(), level) {
		l.to.Log(context.Background(), level, fmt.Sprint(args...))
	}
}

func (l logger) sayf(level slog.Level, format string, args []any) {
	if l.to.Enabled(context.Background(), level) {
		l.to.Log(context.Background(), level, fmt.Sprintf(format, args...))
	}
}

func (l logger) Debug(args ...any)                 { l.say(slog.LevelDebug, args) }
func (l logger) Debugf(format string, args ...any) { l.sayf(slog.LevelDebug, format, args) }
func (l logger) Info(args ...any)                  { l.say(slog.LevelDebug, args) }
func (l logger) Infof(format string, args ...any)  { l.sayf(slog.LevelDebug, format, args) }
func (l logger) Warn(args ...any)                  { l.say(slog.LevelWarn, args) }
func (l logger) Warnf(format string, args ...any)  { l.sayf(slog.LevelWarn, format, args) }
func (l logger) Errorf(format string, args ...any) { l.sayf(slog.LevelError, format, args) }
func (l logger) Fatal(args ...any)                 { l.say(slog.LevelError, args); os.Exit(1) }
func (l logger) Fatalf(format string, args ...any) { l.sayf(slog.LevelError, format, args); os.Exit(1) }

// Error leaves out what virtual-kubelet says before it deletes a pod whose time to stop is over: podClient does
// not let it.
func (l logger) Error(args ...any) {
	level := slog.LevelError
	if len(args) == 1 && args[0] == "Force deleting pod in running state" {
		level = slog.LevelDebug
	}
	l.say(level, args)
}

func (l logger) WithField(key string, value any) vklog.Logger { return logger{l.to.With(key, value)} }

// WithError is also given no error: for a caller of the kubelet API that has no right to it. That is no error
// of vxlet's, and anybody can bring it about, so it is not logged.
func (l logger) WithError(err error) vklog.Logger {
	if err == nil {
		return logger{slog.New(slog.DiscardHandler)}
	}
	return logger{l.to.With("error", err)}
}

func (l logger) WithFields(fields vklog.Fields) vklog.Logger {
	to := l.to
	for key, value := range fields {
		to = to.With(key, value)
	}
	return logger{to}
}
