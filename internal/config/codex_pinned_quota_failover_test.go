package config

import "testing"

func TestCodexPinnedQuotaFailoverLoadsFromV8Layout(t *testing.T) {
	enabled, err := ParseConfigBytes([]byte("config-version: 8\nupstream:\n  codex:\n    pinned-quota-failover: true\n"))
	if err != nil {
		t.Fatalf("load config with pinned-quota-failover: %v", err)
	}
	if !enabled.Codex.PinnedQuotaFailover {
		t.Fatal("upstream.codex.pinned-quota-failover: true was not applied")
	}
}
