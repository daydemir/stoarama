package config

import "testing"

func TestNASDeliveryServeDefaultsOffAndServeNeedsRelay(t *testing.T) {
	t.Setenv("NAS_DELIVERY_SERVE_MODE", "")
	t.Setenv("NAS_DELIVERY_RELAY_ADDR", "relay.example.org:7000")
	t.Setenv("NAS_DELIVERY_RELAY_TOKEN", "relay-token-0123456789")
	cfg, err := Load()
	if err != nil || cfg.NASDeliveryServeMode != NASDeliveryServeOff || cfg.NASDeliveryRelayToken != "" {
		t.Fatalf("default must be off without relay: %+v %v", cfg.NASDeliveryServeMode, err)
	}
	t.Setenv("NAS_DELIVERY_SERVE_MODE", "check")
	if cfg, err = Load(); err != nil || cfg.NASDeliveryServeMode != NASDeliveryServeCheck || cfg.NASDeliveryRelayAddr != "" {
		t.Fatalf("check: %+v %v", cfg.NASDeliveryServeMode, err)
	}
	t.Setenv("NAS_DELIVERY_SERVE_MODE", "serve")
	if cfg, err = Load(); err != nil || cfg.NASDeliveryServeMode != NASDeliveryServeServe || cfg.NASDeliveryRelayAddr != "relay.example.org:7000" {
		t.Fatalf("serve: %+v %v", cfg.NASDeliveryServeMode, err)
	}
	for _, bad := range []struct{ mode, addr, token string }{
		{"on", "relay.example.org:7000", "relay-token-0123456789"},
		{"serve", "relay.example.org", "relay-token-0123456789"},
		{"serve", "relay.example.org:70000", "relay-token-0123456789"},
		{"serve", "relay.example.org:7000", "short"},
		{"serve", "relay.example.org:7000", "relay-token-01234567\"89"},
		{"serve", "relay.example.org:7000", "relay-token-0123456789{{"},
	} {
		t.Setenv("NAS_DELIVERY_SERVE_MODE", bad.mode)
		t.Setenv("NAS_DELIVERY_RELAY_ADDR", bad.addr)
		t.Setenv("NAS_DELIVERY_RELAY_TOKEN", bad.token)
		if _, err := Load(); err == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
}
