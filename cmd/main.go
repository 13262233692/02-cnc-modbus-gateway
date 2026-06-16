package main

import (
	"flag"
	"log"
	"os"
	"strconv"
	"time"

	"cnc-modbus-gateway/internal/config"
	"cnc-modbus-gateway/internal/gateway"
)

func main() {
	configPath := flag.String("config", "config.json", "Path to configuration file")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		if os.IsNotExist(err) {
			log.Printf("Config file %s not found, using default config with demo CNC devices", *configPath)
			cfg = config.DefaultConfig()
			cfg.CNCList = generateDemoCNCConfig()
		} else {
			log.Fatalf("Failed to load config: %v", err)
		}
	}

	gw, err := gateway.New(cfg)
	if err != nil {
		log.Fatalf("Failed to create gateway: %v", err)
	}

	if err := gw.Start(); err != nil {
		log.Fatalf("Failed to start gateway: %v", err)
	}

	gw.WaitForShutdown()
	gw.Stop()
}

func generateDemoCNCConfig() []config.CNCConfig {
	cncList := make([]config.CNCConfig, 0, 50)
	for i := 1; i <= 50; i++ {
		cncList = append(cncList, config.CNCConfig{
			ID:           "CNC-" + padZero(i, 3),
			Name:         "数控机床" + padZero(i, 3),
			Model:        "FANUC-0i-MF",
			Host:         "192.168.1." + strconv.Itoa(100+i),
			Port:         502,
			SlaveID:      1,
			PollInterval: 100 * time.Millisecond,
			RegisterMap: []config.RegisterDef{
				{Name: "spindle_speed", Address: 0, Quantity: 2, DataType: "float32", ByteOrder: "BE", Unit: "rpm"},
				{Name: "tool_wear", Address: 2, Quantity: 2, DataType: "float32", ByteOrder: "BE", Unit: "mm"},
				{Name: "servo_temp_x", Address: 4, Quantity: 2, DataType: "float32", ByteOrder: "BE", Unit: "°C"},
				{Name: "servo_temp_y", Address: 6, Quantity: 2, DataType: "float32", ByteOrder: "BE", Unit: "°C"},
				{Name: "servo_temp_z", Address: 8, Quantity: 2, DataType: "float32", ByteOrder: "BE", Unit: "°C"},
				{Name: "feed_rate", Address: 10, Quantity: 2, DataType: "float32", ByteOrder: "BE", Unit: "mm/min"},
				{Name: "program_number", Address: 12, Quantity: 1, DataType: "uint16", ByteOrder: "BE", Unit: ""},
				{Name: "machine_status", Address: 13, Quantity: 1, DataType: "uint16", ByteOrder: "BE", Unit: ""},
			},
		})
	}
	return cncList
}

func padZero(n, width int) string {
	s := make([]byte, width)
	for i := width - 1; i >= 0; i-- {
		s[i] = byte('0' + n%10)
		n /= 10
	}
	return string(s)
}
