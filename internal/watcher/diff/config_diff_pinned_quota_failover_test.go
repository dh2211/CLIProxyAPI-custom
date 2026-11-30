package diff

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

func TestBuildConfigChangeDetails_CodexPinnedQuotaFailover(t *testing.T) {
	oldCfg := &config.Config{Codex: config.CodexConfig{PinnedQuotaFailover: false}}
	newCfg := &config.Config{Codex: config.CodexConfig{PinnedQuotaFailover: true}}

	changes := BuildConfigChangeDetails(oldCfg, newCfg)
	expectContains(t, changes, "codex.pinned-quota-failover: false -> true")
}
