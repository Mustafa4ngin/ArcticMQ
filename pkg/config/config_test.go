package config

import (
	"testing"
	"time"
)

func TestDefaultConfig(t *testing.T) {
	cfg := Default()
	if cfg.Server.Port != 6542 {
		t.Fatalf("expected port 6542, got %d", cfg.Server.Port)
	}
	if cfg.Broker.DefaultPartitions != 4 {
		t.Fatalf("expected 4 default partitions, got %d", cfg.Broker.DefaultPartitions)
	}
}

func TestDefaultConfigValid(t *testing.T) {
	cfg := Default()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config should be valid: %v", err)
	}
}

func TestInvalidPort(t *testing.T) {
	cfg := Default()
	cfg.Server.Port = 0
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for port 0")
	}
}

func TestInvalidMaxConnections(t *testing.T) {
	cfg := Default()
	cfg.Server.MaxConnections = 0
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for 0 max connections")
	}
}

func TestInvalidMaxTopics(t *testing.T) {
	cfg := Default()
	cfg.Broker.MaxTopics = 0
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for 0 max topics")
	}
}

func TestInvalidPartitions(t *testing.T) {
	cfg := Default()
	cfg.Broker.DefaultPartitions = 0
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for 0 default partitions")
	}
}

func TestInvalidStorageDir(t *testing.T) {
	cfg := Default()
	cfg.Storage.Enabled = true
	cfg.Storage.DataDir = ""
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for empty storage dir")
	}
}

func TestInvalidDLQRetries(t *testing.T) {
	cfg := Default()
	cfg.DLQ.Enabled = true
	cfg.DLQ.MaxRetries = 0
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for 0 max retries")
	}
}

func TestInvalidSessionTimeout(t *testing.T) {
	cfg := Default()
	cfg.Consumer.SessionTimeout = 1 * time.Second
	cfg.Consumer.HeartbeatInterval = 5 * time.Second
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error when session timeout <= heartbeat interval")
	}
}

func TestDisabledStorageSkipsValidation(t *testing.T) {
	cfg := Default()
	cfg.Storage.Enabled = false
	cfg.Storage.DataDir = ""
	if err := cfg.Validate(); err != nil {
		t.Fatalf("disabled storage should skip validation: %v", err)
	}
}