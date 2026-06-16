package config

import (
	"encoding/json"
	"os"
	"time"
)

type CNCConfig struct {
	ID            string        `json:"id"`
	Name          string        `json:"name"`
	Model         string        `json:"model"`
	Host          string        `json:"host"`
	Port          int           `json:"port"`
	SlaveID       byte          `json:"slave_id"`
	PollInterval  time.Duration `json:"poll_interval"`
	RegisterMap   []RegisterDef `json:"register_map"`
}

type RegisterDef struct {
	Name      string `json:"name"`
	Address   uint16 `json:"address"`
	Quantity  uint16 `json:"quantity"`
	DataType  string `json:"data_type"`
	ByteOrder string `json:"byte_order"`
	Unit      string `json:"unit"`
}

type MQTTConfig struct {
	Broker    string `json:"broker"`
	ClientID  string `json:"client_id"`
	Username  string `json:"username"`
	Password  string `json:"password"`
	Topic     string `json:"topic"`
	QoS       byte   `json:"qos"`
}

type SQLiteConfig struct {
	Path        string        `json:"path"`
	MaxRows     int           `json:"max_rows"`
	FlushPeriod time.Duration `json:"flush_period"`
}

type Config struct {
	CNCList  []CNCConfig  `json:"cnc_list"`
	MQTT     MQTTConfig   `json:"mqtt"`
	SQLite   SQLiteConfig `json:"sqlite"`
	PoolSize int          `json:"pool_size"`
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg := &Config{}
	if err := json.Unmarshal(data, cfg); err != nil {
		return nil, err
	}
	if cfg.PoolSize <= 0 {
		cfg.PoolSize = 100
	}
	if cfg.SQLite.MaxRows <= 0 {
		cfg.SQLite.MaxRows = 1000000
	}
	if cfg.SQLite.FlushPeriod <= 0 {
		cfg.SQLite.FlushPeriod = 5 * time.Second
	}
	for i := range cfg.CNCList {
		if cfg.CNCList[i].PollInterval <= 0 {
			cfg.CNCList[i].PollInterval = 100 * time.Millisecond
		}
		if cfg.CNCList[i].Port <= 0 {
			cfg.CNCList[i].Port = 502
		}
	}
	return cfg, nil
}

func DefaultConfig() *Config {
	return &Config{
		PoolSize: 100,
		MQTT: MQTTConfig{
			Broker:   "tcp://localhost:1883",
			ClientID: "cnc-gateway",
			Topic:    "cnc/telemetry",
			QoS:      1,
		},
		SQLite: SQLiteConfig{
			Path:        "./cnc_data.db",
			MaxRows:     1000000,
			FlushPeriod: 5 * time.Second,
		},
	}
}
