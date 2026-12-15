package server

import (
	"testing"
	"time"
)

func TestChildConfigTimeouts(t *testing.T) {
	cfg := childConfig(ChildExtension{}, nil)
	if cfg.StartTimeout != 10*time.Second || cfg.PingInterval != 15*time.Second || cfg.PingTimeout != 15*time.Second {
		t.Errorf("StartTimeout = %v, PingInterval = %v, PingTimeout = %v", cfg.StartTimeout, cfg.PingInterval, cfg.PingTimeout)
	}
	if cfg.IdleTimeout != time.Minute || cfg.RestartDelay != time.Second {
		t.Errorf("IdleTimeout = %v, RestartDelay = %v", cfg.IdleTimeout, cfg.RestartDelay)
	}
}
