package config

import (
	"fmt"
	"time"
)

type Config struct {
	Server   ServerConfig
	Broker   BrokerConfig
	Storage  StorageConfig
	Consumer ConsumerConfig
	DLQ      DLQConfig
	Metrics  MetricsConfig
}

type ServerConfig struct {
	Host            string
	Port            int
	MaxConnections  int
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	IdleTimeout     time.Duration
	MaxMessageSize  int
}

type BrokerConfig struct {
	MaxTopics          int
	MaxPartitions      int
	DefaultPartitions  int
	MaxSubscribers     int
	MessageTTL         time.Duration
	CleanupInterval    time.Duration
}

type StorageConfig struct {
	Enabled        bool
	DataDir        string
	SegmentSize    int64
	MaxSegments    int
	FlushInterval  time.Duration
	CompactEnabled bool
	CompactMinAge  time.Duration
}

type ConsumerConfig struct {
	MaxGroups          int
	RebalanceInterval  time.Duration
	SessionTimeout     time.Duration
	HeartbeatInterval  time.Duration
	MaxPollRecords     int
	FetchMinBytes      int
	FetchMaxWait       time.Duration
}

type DLQConfig struct {
	Enabled         bool
	MaxRetries      int
	InitialBackoff  time.Duration
	MaxBackoff      time.Duration
	BackoffMultiplier float64
	MaxDLQSize      int
}

type MetricsConfig struct {
	Enabled        bool
	ReportInterval time.Duration
	HistogramBins  int
}

func Default() *Config {
	return &Config{
		Server: ServerConfig{
			Host:           "0.0.0.0",
			Port:           6542,
			MaxConnections: 1024,
			ReadTimeout:    30 * time.Second,
			WriteTimeout:   30 * time.Second,
			IdleTimeout:    120 * time.Second,
			MaxMessageSize: 1 << 20, // 1 MB
		},
		Broker: BrokerConfig{
			MaxTopics:         1000,
			MaxPartitions:     64,
			DefaultPartitions: 4,
			MaxSubscribers:    10000,
			MessageTTL:        24 * time.Hour,
			CleanupInterval:   5 * time.Minute,
		},
		Storage: StorageConfig{
			Enabled:        true,
			DataDir:        "./data",
			SegmentSize:    64 << 20, // 64 MB
			MaxSegments:    100,
			FlushInterval:  1 * time.Second,
			CompactEnabled: true,
			CompactMinAge:  1 * time.Hour,
		},
		Consumer: ConsumerConfig{
			MaxGroups:         500,
			RebalanceInterval: 10 * time.Second,
			SessionTimeout:    30 * time.Second,
			HeartbeatInterval: 3 * time.Second,
			MaxPollRecords:    500,
			FetchMinBytes:     1,
			FetchMaxWait:      500 * time.Millisecond,
		},
		DLQ: DLQConfig{
			Enabled:           true,
			MaxRetries:        5,
			InitialBackoff:    1 * time.Second,
			MaxBackoff:        5 * time.Minute,
			BackoffMultiplier: 2.0,
			MaxDLQSize:        100000,
		},
		Metrics: MetricsConfig{
			Enabled:        true,
			ReportInterval: 10 * time.Second,
			HistogramBins:  20,
		},
	}
}

func (c *Config) Validate() error {
	if c.Server.Port < 1 || c.Server.Port > 65535 {
		return fmt.Errorf("invalid server port: %d", c.Server.Port)
	}
	if c.Server.MaxConnections < 1 {
		return fmt.Errorf("max connections must be at least 1")
	}
	if c.Server.MaxMessageSize < 64 {
		return fmt.Errorf("max message size must be at least 64 bytes")
	}
	if c.Broker.MaxTopics < 1 {
		return fmt.Errorf("max topics must be at least 1")
	}
	if c.Broker.MaxPartitions < 1 {
		return fmt.Errorf("max partitions must be at least 1")
	}
	if c.Broker.DefaultPartitions < 1 || c.Broker.DefaultPartitions > c.Broker.MaxPartitions {
		return fmt.Errorf("default partitions must be between 1 and %d", c.Broker.MaxPartitions)
	}
	if c.Storage.Enabled {
		if c.Storage.DataDir == "" {
			return fmt.Errorf("storage data dir cannot be empty when storage is enabled")
		}
		if c.Storage.SegmentSize < 1024 {
			return fmt.Errorf("segment size must be at least 1024 bytes")
		}
	}
	if c.DLQ.Enabled {
		if c.DLQ.MaxRetries < 1 {
			return fmt.Errorf("DLQ max retries must be at least 1")
		}
		if c.DLQ.BackoffMultiplier < 1.0 {
			return fmt.Errorf("backoff multiplier must be at least 1.0")
		}
	}
	if c.Consumer.SessionTimeout <= c.Consumer.HeartbeatInterval {
		return fmt.Errorf("session timeout must be greater than heartbeat interval")
	}
	return nil
}