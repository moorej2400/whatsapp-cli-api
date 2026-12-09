package config

import (
	"fmt"
	"os"
	"path/filepath"
	"time"
)

const (
	BaseDir        = "/home/YOUR_USER/tools/whatsapp"
	ConfigDir      = "/home/YOUR_USER/.config/whatsapp"
	MediaDir       = "/home/YOUR_USER/tools/whatsapp/media"
	LogPath        = "/home/YOUR_USER/tools/whatsapp/daemon.log"
	WatchdogScript = "/home/YOUR_USER/tools/whatsapp/scripts/watchdog.sh"
	BinaryPath     = "/home/YOUR_USER/tools/whatsapp/bin/wa"

	SessionDBPath = "/home/YOUR_USER/.config/whatsapp/session.db"
	SocketPath    = "/home/YOUR_USER/.config/whatsapp/daemon.sock"
	DaemonPIDPath = "/home/YOUR_USER/.config/whatsapp/daemon.pid"
	WatchdogPID   = "/home/YOUR_USER/.config/whatsapp/watchdog.pid"
	WatchdogLock  = "/home/YOUR_USER/.config/whatsapp/watchdog.lock"
	StopSentinel  = "/home/YOUR_USER/.config/whatsapp/daemon.stop"

	// PushEnvPath is an optional KEY=VALUE file (mode 0600, never committed) loaded by the daemon on every
	// start; holds GROKBOT_WEBHOOK_URL / GROKBOT_WEBHOOK_SECRET etc. Override with GROKBOT_ENV_FILE.
	PushEnvPath = "/home/YOUR_USER/.config/whatsapp/push.env"

	QRDir     = "/workspace/whatsapp"
	QRPNGPath = "/workspace/whatsapp/link-qr.png"

	DefaultTimezone = "America/New_York"
)

// EnsureDirs creates required directories and enforces 0700 on ConfigDir.
func EnsureDirs() error {
	if err := os.MkdirAll(ConfigDir, 0700); err != nil {
		return fmt.Errorf("mkdir %s: %w", ConfigDir, err)
	}
	if err := os.Chmod(ConfigDir, 0700); err != nil {
		return fmt.Errorf("chmod 700 %s: %w", ConfigDir, err)
	}
	for _, d := range []string{BaseDir, MediaDir, filepath.Dir(BinaryPath), QRDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			return fmt.Errorf("mkdir %s: %w", d, err)
		}
	}
	return nil
}

// DBPath can be overridden with WA_DB (testing only).
var DBPath = func() string {
	if v := os.Getenv("WA_DB"); v != "" {
		return v
	}
	return "/home/YOUR_USER/tools/whatsapp/wa.db"
}()

var cachedLoc *time.Location

// DisplayLocation returns America/New_York (or time.Local fallback).
func DisplayLocation() *time.Location {
	if cachedLoc != nil {
		return cachedLoc
	}
	loc, err := time.LoadLocation(DefaultTimezone)
	if err != nil {
		loc = time.Local
	}
	cachedLoc = loc
	return loc
}

// FormatTS formats Unix seconds in the user's America/New_York timezone with zone label.
func FormatTS(unixSec int64) string {
	if unixSec <= 0 {
		return "-"
	}
	return time.Unix(unixSec, 0).In(DisplayLocation()).Format("2006-01-02 15:04:05 MST")
}
