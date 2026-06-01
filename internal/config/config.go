package config

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Server ServerConfig `yaml:"server"`
	Agent  AgentConfig  `yaml:"agent"`
	Kafka  KafkaConfig  `yaml:"kafka"`
}

type ServerConfig struct {
	Transport  string      `yaml:"transport"`
	Address    string      `yaml:"address"`
	SocketMode os.FileMode `yaml:"socket_mode"`
}

type AgentConfig struct {
	BizID     int            `yaml:"bizid"`
	CloudID   int            `yaml:"cloudid"`
	IP        string         `yaml:"ip"`
	Hostname  string         `yaml:"hostname"`
	BKAgentID string         `yaml:"bk_agent_id"`
	BKHostID  int            `yaml:"bk_host_id"`
	Extras    map[string]any `yaml:"extras,omitempty"`
}

type KafkaConfig struct {
	Enabled bool     `yaml:"enabled"`
	Brokers []string `yaml:"brokers"`
	Topic   string   `yaml:"topic"`
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	cfg.applyDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) applyDefaults() {
	if c.Server.Transport == "" {
		c.Server.Transport = "unix"
	}
	if c.Server.Address == "" {
		c.Server.Address = "/tmp/ipc.state.report"
	}
	if c.Server.SocketMode == 0 {
		c.Server.SocketMode = 0o666
	}
	if c.Agent.IP == "" {
		c.Agent.IP = "127.0.0.1"
	}
	if c.Agent.Hostname == "" {
		if h, err := os.Hostname(); err == nil {
			c.Agent.Hostname = h
		} else {
			c.Agent.Hostname = "mock-host"
		}
	}
}

func (c *Config) validate() error {
	switch c.Server.Transport {
	case "unix", "tcp":
	default:
		return fmt.Errorf("server.transport must be unix or tcp, got %q", c.Server.Transport)
	}
	if c.Kafka.Enabled {
		if len(c.Kafka.Brokers) == 0 {
			return fmt.Errorf("kafka.brokers required when kafka.enabled=true")
		}
		if c.Kafka.Topic == "" {
			return fmt.Errorf("kafka.topic required when kafka.enabled=true")
		}
	}
	return nil
}
