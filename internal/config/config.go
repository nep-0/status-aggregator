package config

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/spf13/viper"
)

// Config contains the service's deployment configuration.
type Config struct {
	Server    ServerConfig            `mapstructure:"server"`
	Database  DatabaseConfig          `mapstructure:"database"`
	Retention time.Duration           `mapstructure:"-"`
	Ntfy      NtfyConfig              `mapstructure:"ntfy"`
	Streams   map[string]StreamConfig `mapstructure:"streams"`
	Sources   map[string]SourceConfig `mapstructure:"sources"`
}

// ServerConfig configures the HTTP listener.
type ServerConfig struct {
	Listen string `mapstructure:"listen"`
}

// DatabaseConfig configures persistent state storage.
type DatabaseConfig struct {
	Path string `mapstructure:"path"`
}

// NtfyConfig configures snapshot publication.
type NtfyConfig struct {
	BaseURL      string `mapstructure:"base_url"`
	PublishToken string `mapstructure:"publish_token"`
}

// StreamConfig configures one logical stream's ntfy destination.
type StreamConfig struct {
	Topic string `mapstructure:"topic"`
}

// SourceConfig configures a producer's credentials and stream grants.
type SourceConfig struct {
	TokenSHA256 []string `mapstructure:"token_sha256"`
	Streams     []string `mapstructure:"streams"`
}

// Load reads, expands environment variables in, and validates a YAML config file.
func Load(path string) (Config, error) {
	v := viper.New()
	v.SetConfigFile(path)
	if err := v.ReadInConfig(); err != nil {
		return Config{}, fmt.Errorf("read config: %w", err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return Config{}, fmt.Errorf("decode config: %w", err)
	}
	cfg.Retention = 24 * time.Hour
	if value := os.ExpandEnv(v.GetString("retention")); value != "" {
		retention, err := time.ParseDuration(value)
		if err != nil {
			return Config{}, fmt.Errorf("parse retention: %w", err)
		}
		cfg.Retention = retention
	}
	cfg.Ntfy.BaseURL = os.ExpandEnv(cfg.Ntfy.BaseURL)
	cfg.Ntfy.PublishToken = os.ExpandEnv(cfg.Ntfy.PublishToken)
	for name, stream := range cfg.Streams {
		stream.Topic = os.ExpandEnv(stream.Topic)
		cfg.Streams[name] = stream
	}
	for id, source := range cfg.Sources {
		for i, tokenHash := range source.TokenSHA256 {
			source.TokenSHA256[i] = os.ExpandEnv(tokenHash)
		}
		cfg.Sources[id] = source
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks required settings and source-to-stream grants.
func (cfg Config) Validate() error {
	if cfg.Server.Listen == "" {
		return errors.New("server.listen is required")
	}
	if cfg.Database.Path == "" {
		return errors.New("database.path is required")
	}
	if cfg.Retention <= 0 {
		return errors.New("retention must be positive")
	}
	if cfg.Ntfy.BaseURL == "" {
		return errors.New("ntfy.base_url is required")
	}
	if strings.HasPrefix(cfg.Ntfy.PublishToken, "${") {
		return errors.New("ntfy.publish_token is unresolved")
	}
	if len(cfg.Streams) == 0 {
		return errors.New("at least one stream is required")
	}
	for name, stream := range cfg.Streams {
		if strings.TrimSpace(name) == "" || stream.Topic == "" || strings.HasPrefix(stream.Topic, "${") {
			return fmt.Errorf("stream %q requires a topic", name)
		}
	}
	if len(cfg.Sources) == 0 {
		return errors.New("at least one source is required")
	}
	for id, source := range cfg.Sources {
		if strings.TrimSpace(id) == "" || len(source.TokenSHA256) == 0 || len(source.Streams) == 0 {
			return fmt.Errorf("source %q requires token_sha256 and streams", id)
		}
		for _, tokenHash := range source.TokenSHA256 {
			if strings.HasPrefix(tokenHash, "${") {
				return fmt.Errorf("source %q token hash is unresolved", id)
			}
			raw, err := hex.DecodeString(tokenHash)
			if err != nil || len(raw) != 32 {
				return fmt.Errorf("source %q has invalid SHA-256 token hash", id)
			}
		}
		for _, stream := range source.Streams {
			if _, ok := cfg.Streams[stream]; !ok {
				return fmt.Errorf("source %q references unknown stream %q", id, stream)
			}
		}
	}
	return nil
}
