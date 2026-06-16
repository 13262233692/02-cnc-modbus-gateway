package gateway

import (
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"cnc-modbus-gateway/internal/config"
	"cnc-modbus-gateway/internal/mqtt"
	"cnc-modbus-gateway/internal/pool"
	"cnc-modbus-gateway/internal/storage"
)

type Gateway struct {
	cfg        *config.Config
	telemetry  chan pool.TelemetryData
	bufStore   *storage.BufferStore
	cncMgr     *pool.CNCManager
	publisher  *mqtt.Publisher
	mu         sync.RWMutex
	running    bool
}

func New(cfg *config.Config) (*Gateway, error) {
	telemetry := make(chan pool.TelemetryData, 10000)

	bufStore, err := storage.NewBufferStore(cfg.SQLite, telemetry)
	if err != nil {
		return nil, err
	}

	cncMgr := pool.NewCNCManager(cfg, telemetry)
	publisher := mqtt.NewPublisher(cfg.MQTT, bufStore, bufStore.BufferedChannel())

	return &Gateway{
		cfg:       cfg,
		telemetry: telemetry,
		bufStore:  bufStore,
		cncMgr:    cncMgr,
		publisher: publisher,
	}, nil
}

func (g *Gateway) Start() error {
	g.mu.Lock()
	if g.running {
		g.mu.Unlock()
		return nil
	}
	g.running = true
	g.mu.Unlock()

	log.Println("Starting CNC Modbus Gateway...")

	g.bufStore.Start()
	log.Println("SQLite buffer store started")

	g.cncMgr.Start()
	log.Printf("CNC Manager started with %d configured machines", len(g.cfg.CNCList))

	if err := g.publisher.Start(); err != nil {
		log.Printf("MQTT publisher start warning: %v", err)
	} else {
		log.Println("MQTT publisher started")
	}

	log.Println("CNC Modbus Gateway started successfully")
	return nil
}

func (g *Gateway) WaitForShutdown() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	log.Println("Shutdown signal received")
}

func (g *Gateway) Stop() {
	g.mu.Lock()
	if !g.running {
		g.mu.Unlock()
		return
	}
	g.running = false
	g.mu.Unlock()

	log.Println("Stopping CNC Modbus Gateway...")

	log.Println("Stopping CNC Manager...")
	g.cncMgr.Stop()

	log.Println("Stopping MQTT publisher...")
	g.publisher.Stop()

	log.Println("Stopping SQLite buffer store...")
	g.bufStore.Stop()

	close(g.telemetry)

	log.Println("CNC Modbus Gateway stopped")
}

func (g *Gateway) CNCManager() *pool.CNCManager {
	return g.cncMgr
}

func (g *Gateway) BufferStore() *storage.BufferStore {
	return g.bufStore
}

func (g *Gateway) Publisher() *mqtt.Publisher {
	return g.publisher
}
