// Package config loads all runtime settings from environment variables.
// Nothing network-related is hardcoded: every host, address and interval
// can be overridden through the documented ROCKETMQ_* variables.
package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// ModeLive is the only supported data mode: the dashboard always talks to a
// real RocketMQ NameServer / Broker. The variable is retained so existing
// ROCKETMQ_DASH_MODE=live startup scripts keep working; any other value is
// normalized to live.
const ModeLive = "live"

// Config is the single authoritative runtime configuration source.
type Config struct {
	// NameServers is the list of RocketMQ NameServer addresses (host:port).
	NameServers []string
	// Listen is the HTTP listen address of the dashboard, e.g. ":8080".
	Listen string
	// Mode is always ModeLive; kept for configuration compatibility.
	Mode string
	// Refresh is the interval between background cluster snapshots.
	Refresh time.Duration
	// Timeout is the Remoting invoke timeout for a single RPC.
	Timeout time.Duration
}

// Load reads configuration from environment variables and applies defaults.
func Load() Config {
	c := Config{
		NameServers: splitAddrs(getenv("ROCKETMQ_NAMESRV_ADDR", "127.0.0.1:9876")),
		Listen:      getenv("ROCKETMQ_DASH_LISTEN", ":8080"),
		Mode:        strings.ToLower(getenv("ROCKETMQ_DASH_MODE", ModeLive)),
		Refresh:     time.Duration(getenvInt("ROCKETMQ_DASH_REFRESH", 5)) * time.Second,
		Timeout:     time.Duration(getenvInt("ROCKETMQ_DASH_TIMEOUT_MS", 3000)) * time.Millisecond,
	}
	// Only live data is supported; normalize any legacy/unknown value.
	c.Mode = ModeLive
	if c.Refresh <= 0 {
		c.Refresh = 5 * time.Second
	}
	if c.Timeout <= 0 {
		c.Timeout = 3 * time.Second
	}
	return c
}

func getenv(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func getenvInt(key string, fallback int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func splitAddrs(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if addr := strings.TrimSpace(p); addr != "" {
			out = append(out, addr)
		}
	}
	if len(out) == 0 {
		out = append(out, "127.0.0.1:9876")
	}
	return out
}
