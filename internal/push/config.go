package push

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Environment variables (all optional; push is off unless a target is configured).
const (
	EnvURL            = "GROKBOT_WEBHOOK_URL"               // single target URL
	EnvSecret         = "GROKBOT_WEBHOOK_SECRET"            // single target signing secret
	EnvTargetsFile    = "GROKBOT_PUSH_TARGETS_FILE"         // JSON file with more targets (gitignored)
	EnvEvents         = "GROKBOT_PUSH_EVENTS"               // comma list, "*" for all (default message.received)
	EnvChats          = "GROKBOT_PUSH_CHATS"                // allow-list of chats
	EnvExcludeChats   = "GROKBOT_PUSH_EXCLUDE_CHATS"        // deny-list of chats
	EnvSenders        = "GROKBOT_PUSH_SENDERS"              // allow-list of senders
	EnvExcludeSenders = "GROKBOT_PUSH_EXCLUDE_SENDERS"      // deny-list of senders
	EnvCoalesce         = "GROKBOT_PUSH_COALESCE_SECONDS"      // receipt merge window (default 2)
	EnvPresenceMin      = "GROKBOT_PUSH_PRESENCE_MIN_SECONDS"  // presence rate limit (default 10)
	EnvIncludeStickers  = "GROKBOT_PUSH_INCLUDE_STICKERS"      // "1"/"true"/"yes"/"on" to allow sticker alerts (default off)
)

func splitList(s string) []string {
	var out []string
	for _, p := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ';' || r == '\n' }) {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func seconds(s string) time.Duration {
	f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || f < 0 {
		return 0
	}
	return time.Duration(f * float64(time.Second))
}

func validURL(raw string) bool {
	l := strings.ToLower(raw)
	return (strings.HasPrefix(l, "https://") || strings.HasPrefix(l, "http://")) && len(raw) > 8
}

// envTruthy parses common truthy env values (1/true/yes/on); everything else is false.
func envTruthy(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// targetsFile is the JSON schema of GROKBOT_PUSH_TARGETS_FILE:
//
//	{"targets":[{"name":"a","url":"https://...","secret":"...","events":["message.*"]}]}
type targetsFile struct {
	Targets []Target `json:"targets"`
}

// ConfigFromEnv builds a Config from the environment. Problems are logged (never with URLs or secrets)
// and the offending target is skipped. The returned Config may have no targets.
func ConfigFromEnv(getenv func(string) string, log Logger) Config {
	if log == nil {
		log = nopLogger{}
	}
	cfg := Config{
		Events:              splitList(getenv(EnvEvents)),
		Chats:               splitList(getenv(EnvChats)),
		ExcludeChats:        splitList(getenv(EnvExcludeChats)),
		Senders:             splitList(getenv(EnvSenders)),
		ExcludeSenders:      splitList(getenv(EnvExcludeSenders)),
		CoalesceWindow:      seconds(getenv(EnvCoalesce)),
		PresenceMinInterval: seconds(getenv(EnvPresenceMin)),
		IncludeStickers:     envTruthy(getenv(EnvIncludeStickers)),
		Log:                 log,
	}
	if raw := strings.TrimSpace(getenv(EnvURL)); raw != "" {
		switch {
		case getenv(EnvSecret) == "":
			log.Warnf("webhook push: %s is set but %s is empty; skipping that target (refusing to send unsigned events)", EnvURL, EnvSecret)
		case !validURL(raw):
			log.Warnf("webhook push: %s is not a valid http(s) URL; skipping that target", EnvURL)
		default:
			cfg.Targets = append(cfg.Targets, Target{Name: "default", URL: raw, Secret: getenv(EnvSecret)})
		}
	}
	if path := strings.TrimSpace(getenv(EnvTargetsFile)); path != "" {
		b, err := os.ReadFile(path)
		var tf targetsFile
		if err == nil {
			err = json.Unmarshal(b, &tf)
		}
		if err != nil {
			log.Warnf("webhook push: cannot read targets file (%s): ignoring it", EnvTargetsFile)
		}
		for i, t := range tf.Targets {
			if t.Name == "" {
				t.Name = fmt.Sprintf("file%d", i+1)
			}
			if t.Secret == "" || !validURL(t.URL) {
				log.Warnf("webhook push: targets file entry %q needs an http(s) url and a secret; skipping", t.Name)
				continue
			}
			cfg.Targets = append(cfg.Targets, t)
		}
	}
	return cfg
}

// FromEnv returns a Pusher configured from the environment, or nil (push disabled) when no valid target exists.
func FromEnv(getenv func(string) string, log Logger) *Pusher {
	if log == nil {
		log = nopLogger{}
	}
	cfg := ConfigFromEnv(getenv, log)
	if len(cfg.Targets) == 0 {
		return nil
	}
	p := New(cfg)
	if p != nil {
		evs := cfg.Events
		if len(evs) == 0 {
			evs = []string{EventMessageReceived}
		}
		log.Infof("webhook push enabled: %d target(s), events=%s, chat filters: allow=%d deny=%d, sender filters: allow=%d deny=%d",
			p.NumTargets(), strings.Join(evs, ","), len(cfg.Chats), len(cfg.ExcludeChats), len(cfg.Senders), len(cfg.ExcludeSenders))
	}
	return p
}

// LoadEnvFile reads KEY=VALUE lines (comments, blank lines, "export " prefixes and simple quotes allowed)
// from path and sets each key that is not already present in the process environment via setenv.
// It returns the names (never values) of the keys it set. A missing file is not an error.
func LoadEnvFile(path string, getenv func(string) string, setenv func(k, v string) error) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	var set []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 1<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimSpace(strings.TrimPrefix(line, "export "))
		k, v, ok := strings.Cut(line, "=")
		k = strings.TrimSpace(k)
		if !ok || k == "" {
			continue
		}
		v = strings.TrimSpace(v)
		if len(v) >= 2 && (v[0] == '"' && v[len(v)-1] == '"' || v[0] == '\'' && v[len(v)-1] == '\'') {
			v = v[1 : len(v)-1]
		}
		if getenv(k) != "" {
			continue // explicit environment wins
		}
		if err := setenv(k, v); err != nil {
			return set, err
		}
		set = append(set, k)
	}
	return set, sc.Err()
}

// EnvFilePermWarning returns a message if the env file is readable by group/others.
func EnvFilePermWarning(path string) string {
	st, err := os.Stat(path)
	if err != nil || st.Mode().Perm()&0o077 == 0 {
		return ""
	}
	return fmt.Sprintf("%s is accessible by other users (mode %o); run: chmod 600 on it", path, st.Mode().Perm())
}
