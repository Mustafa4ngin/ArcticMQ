package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestConfigLoaderDefaults(t *testing.T) {
	loader := NewConfigLoader("ARCTTEST", "")
	cfg, err := loader.Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if cfg.Server.Port != 6542 {
		t.Errorf("expected default port 6542, got %d", cfg.Server.Port)
	}
	if cfg.Broker.MaxTopics != 1000 {
		t.Errorf("expected default MaxTopics 1000, got %d", cfg.Broker.MaxTopics)
	}
	if cfg.Broker.DefaultPartitions != 4 {
		t.Errorf("expected default partitions 4, got %d", cfg.Broker.DefaultPartitions)
	}
}

func TestConfigLoaderFromEnv(t *testing.T) {
	os.Setenv("ARCTTEST_HOST", "10.0.0.1")
	os.Setenv("ARCTTEST_PORT", "9999")
	os.Setenv("ARCTTEST_MAX_CONNECTIONS", "512")
	os.Setenv("ARCTTEST_MAX_TOPICS", "5000")
	os.Setenv("ARCTTEST_DATA_DIR", "/tmp/testdata")
	os.Setenv("ARCTTEST_STORAGE_ENABLED", "true")
	defer func() {
		os.Unsetenv("ARCTTEST_HOST")
		os.Unsetenv("ARCTTEST_PORT")
		os.Unsetenv("ARCTTEST_MAX_CONNECTIONS")
		os.Unsetenv("ARCTTEST_MAX_TOPICS")
		os.Unsetenv("ARCTTEST_DATA_DIR")
		os.Unsetenv("ARCTTEST_STORAGE_ENABLED")
	}()

	loader := NewConfigLoader("ARCTTEST", "")
	cfg, err := loader.Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if cfg.Server.Host != "10.0.0.1" {
		t.Errorf("expected host 10.0.0.1, got %s", cfg.Server.Host)
	}
	if cfg.Server.Port != 9999 {
		t.Errorf("expected port 9999, got %d", cfg.Server.Port)
	}
	if cfg.Server.MaxConnections != 512 {
		t.Errorf("expected max_connections 512, got %d", cfg.Server.MaxConnections)
	}
	if cfg.Broker.MaxTopics != 5000 {
		t.Errorf("expected max_topics 5000, got %d", cfg.Broker.MaxTopics)
	}
	if cfg.Storage.DataDir != "/tmp/testdata" {
		t.Errorf("expected data_dir /tmp/testdata, got %s", cfg.Storage.DataDir)
	}
	if !cfg.Storage.Enabled {
		t.Error("expected storage enabled")
	}
}

func TestConfigLoaderFromJSON(t *testing.T) {
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "config.json")
	content := `{
		"server": {"host": "192.168.1.1", "port": 7777, "max_connections": 256},
		"broker": {"max_topics": 2000, "default_partitions": 8, "message_ttl": "48h"},
		"storage": {"enabled": true, "data_dir": "/var/data", "segment_size": 134217728}
	}`
	if err := os.WriteFile(cfgFile, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	loader := NewConfigLoader("NOEXIST", cfgFile)
	cfg, err := loader.Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if cfg.Server.Host != "192.168.1.1" {
		t.Errorf("expected host 192.168.1.1, got %s", cfg.Server.Host)
	}
	if cfg.Server.Port != 7777 {
		t.Errorf("expected port 7777, got %d", cfg.Server.Port)
	}
	if cfg.Broker.MaxTopics != 2000 {
		t.Errorf("expected max_topics 2000, got %d", cfg.Broker.MaxTopics)
	}
	if cfg.Broker.DefaultPartitions != 8 {
		t.Errorf("expected default_partitions 8, got %d", cfg.Broker.DefaultPartitions)
	}
	if cfg.Storage.SegmentSize != 134217728 {
		t.Errorf("expected segment_size 134217728, got %d", cfg.Storage.SegmentSize)
	}
}

func TestConfigLoaderEnvOverridesFile(t *testing.T) {
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "config.json")
	content := `{"server": {"port": 7777}}`
	os.WriteFile(cfgFile, []byte(content), 0644)

	os.Setenv("ENVPRI_PORT", "8888")
	defer os.Unsetenv("ENVPRI_PORT")

	loader := NewConfigLoader("ENVPRI", cfgFile)
	cfg, err := loader.Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if cfg.Server.Port != 8888 {
		t.Errorf("expected env override port 8888, got %d", cfg.Server.Port)
	}
}

func TestConfigLoaderInvalidJSON(t *testing.T) {
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "bad.json")
	os.WriteFile(cfgFile, []byte("{invalid json"), 0644)

	loader := NewConfigLoader("TEST", cfgFile)
	_, err := loader.Load()
	if err == nil {
		t.Error("expected error for invalid JSON")
	}
}

func TestConfigLoaderMissingFile(t *testing.T) {
	loader := NewConfigLoader("TEST", "/nonexistent/file.json")
	cfg, err := loader.Load()
	if err != nil {
		t.Fatalf("missing file should not error, got: %v", err)
	}
	if cfg.Server.Port != 6542 {
		t.Errorf("expected defaults, got port %d", cfg.Server.Port)
	}
}

func TestConfigLoaderEnvBoolFalse(t *testing.T) {
	os.Setenv("BOOLTEST_STORAGE_ENABLED", "false")
	defer os.Unsetenv("BOOLTEST_STORAGE_ENABLED")

	loader := NewConfigLoader("BOOLTEST", "")
	cfg, _ := loader.Load()
	if cfg.Storage.Enabled {
		t.Error("expected storage disabled with env=false")
	}
}

func TestConfigLoaderEnvInvalidPort(t *testing.T) {
	os.Setenv("BADENV_PORT", "notanumber")
	defer os.Unsetenv("BADENV_PORT")

	loader := NewConfigLoader("BADENV", "")
	cfg, _ := loader.Load()
	if cfg.Server.Port != 6542 {
		t.Errorf("expected default port on invalid env, got %d", cfg.Server.Port)
	}
}

func TestConfigLoaderDefaultPrefix(t *testing.T) {
	loader := NewConfigLoader("", "")
	if loader.envPrefix != "ARCTICMQ" {
		t.Errorf("expected default prefix ARCTICMQ, got %s", loader.envPrefix)
	}
}