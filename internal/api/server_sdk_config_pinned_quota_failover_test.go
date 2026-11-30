package api

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

func TestEffectiveSDKConfigCopiesCodexPinnedQuotaFailover(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		cfg := &config.Config{Codex: config.CodexConfig{PinnedQuotaFailover: enabled}}

		sdkCfg := effectiveSDKConfig(cfg)
		if sdkCfg == nil || sdkCfg.CodexPinnedQuotaFailover != enabled {
			t.Fatalf("CodexPinnedQuotaFailover does not match %t", enabled)
		}
	}
}
