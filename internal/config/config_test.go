package config

import (
	"strings"
	"testing"
	"time"
)

func TestValidate(t *testing.T) {
	cfg := Config{
		Server:    ServerConfig{Listen: "127.0.0.1:8080"},
		Database:  DatabaseConfig{Path: "status.db"},
		Retention: 24 * time.Hour,
		Ntfy:      NtfyConfig{BaseURL: "https://ntfy.sh", PublishToken: "publish-token"},
		Streams:   map[string]StreamConfig{"home": {Topic: "private-topic"}},
		Sources: map[string]SourceConfig{
			"codex-runtime": {
				TokenSHA256: []string{strings.Repeat("a", 64)},
				Streams:     []string{"home"},
			},
		},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}

	cfg.Sources["codex-runtime"] = SourceConfig{
		TokenSHA256: []string{strings.Repeat("a", 64)},
		Streams:     []string{"missing"},
	}
	if err := cfg.Validate(); err == nil {
		t.Error("Validate() error = nil, want unknown stream error")
	}
}
