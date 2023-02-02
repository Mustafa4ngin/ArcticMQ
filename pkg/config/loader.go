package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

var (
	ErrConfigFileNotFound = errors.New("config file not found")
	ErrConfigParseError   = errors.New("config parse error")
)

// ConfigLoader loads configuration from environment variables and JSON files.
type ConfigLoader struct {
	envPrefix string
	filePath  string
}

// NewConfigLoader creates a config loader.
func NewConfigLoader(envPrefix, filePath string) *ConfigLoader {
	if envPrefix == "" {
		envPrefix = "ARCTICMQ"
	}
	return &ConfigLoader{
		envPrefix: envPrefix,
		filePath:  filePath,
	}
}

// Load loads configuration with priority: env vars > file > defaults.
func (cl *ConfigLoader) Load() (*Config, error) {
	cfg := Default()

	if cl.filePath != "" {
		if err := cl.loadFromFile(cfg); err != nil && !os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %v", ErrConfigParseError, err)
		}
	}

	cl.loadFromEnv(cfg)

	return cfg, nil
}

func (cl *ConfigLoader) loadFromFile(cfg *Config) error {
	data, err := os.ReadFile(cl.filePath)
	if err != nil {
		return err
	}

	var fileConfig struct {
		Server struct {
			Host           string `json:"host"`
			Port           int    `json:"port"`
			MaxConnections int    `json:"max_connections"`
			MaxMessageSize int    `json:"max_message_size"`
		} `json:"server"`
		Broker struct {
			MaxTopics         int    `json:"max_topics"`
			MaxPartitions     int    `json:"max_partitions"`
			DefaultPartitions int    `json:"default_partitions"`
			MessageTTL        string `json:"message_ttl"`
		} `json:"broker"`
		Storage struct {
			Enabled     bool   `json:"enabled"`
			DataDir     string `json:"data_dir"`
			SegmentSize int64  `json:"segment_size"`
		} `json:"storage"`
	}

	if err := json.Unmarshal(data, &fileConfig); err != nil {
		return err
	}

	if fileConfig.Server.Host != "" {
		cfg.Server.Host = fileConfig.Server.Host
	}
	if fileConfig.Server.Port > 0 {
		cfg.Server.Port = fileConfig.Server.Port
	}
	if fileConfig.Server.MaxConnections > 0 {
		cfg.Server.MaxConnections = fileConfig.Server.MaxConnections
	}
	if fileConfig.Server.MaxMessageSize > 0 {
		cfg.Server.MaxMessageSize = fileConfig.Server.MaxMessageSize
	}
	if fileConfig.Broker.MaxTopics > 0 {
		cfg.Broker.MaxTopics = fileConfig.Broker.MaxTopics
	}
	if fileConfig.Broker.MaxPartitions > 0 {
		cfg.Broker.MaxPartitions = fileConfig.Broker.MaxPartitions
	}
	if fileConfig.Broker.DefaultPartitions > 0 {
		cfg.Broker.DefaultPartitions = fileConfig.Broker.DefaultPartitions
	}
	if fileConfig.Broker.MessageTTL != "" {
		if d, err := time.ParseDuration(fileConfig.Broker.MessageTTL); err == nil {
			cfg.Broker.MessageTTL = d
		}
	}
	if fileConfig.Storage.DataDir != "" {
		cfg.Storage.DataDir = fileConfig.Storage.DataDir
	}
	cfg.Storage.Enabled = fileConfig.Storage.Enabled
	if fileConfig.Storage.SegmentSize > 0 {
		cfg.Storage.SegmentSize = fileConfig.Storage.SegmentSize
	}

	return nil
}

func (cl *ConfigLoader) loadFromEnv(cfg *Config) {
	if v := cl.getEnv("HOST"); v != "" {
		cfg.Server.Host = v
	}
	if v := cl.getEnvInt("PORT"); v > 0 {
		cfg.Server.Port = v
	}
	if v := cl.getEnvInt("MAX_CONNECTIONS"); v > 0 {
		cfg.Server.MaxConnections = v
	}
	if v := cl.getEnvInt("MAX_TOPICS"); v > 0 {
		cfg.Broker.MaxTopics = v
	}
	if v := cl.getEnvInt("MAX_PARTITIONS"); v > 0 {
		cfg.Broker.MaxPartitions = v
	}
	if v := cl.getEnvInt("DEFAULT_PARTITIONS"); v > 0 {
		cfg.Broker.DefaultPartitions = v
	}
	if v := cl.getEnv("DATA_DIR"); v != "" {
		cfg.Storage.DataDir = v
	}
	if v := cl.getEnvBool("STORAGE_ENABLED"); v != nil {
		cfg.Storage.Enabled = *v
	}
}

func (cl *ConfigLoader) getEnv(key string) string {
	return os.Getenv(cl.envPrefix + "_" + key)
}

func (cl *ConfigLoader) getEnvInt(key string) int {
	v := cl.getEnv(key)
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0
	}
	return n
}

func (cl *ConfigLoader) getEnvBool(key string) *bool {
	v := cl.getEnv(key)
	if v == "" {
		return nil
	}
	b := strings.ToLower(v) == "true" || v == "1"
	return &b
}