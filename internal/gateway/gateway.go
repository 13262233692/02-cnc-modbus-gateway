package gateway

import (
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"cnc-modbus-gateway/internal/api"
	"cnc-modbus-gateway/internal/config"
	"cnc-modbus-gateway/internal/deadband"
	"cnc-modbus-gateway/internal/mqtt"
	"cnc-modbus-gateway/internal/pool"
	"cnc-modbus-gateway/internal/storage"
)

type Gateway struct {
	cfg            *config.Config
	telemetry      chan pool.TelemetryData
	thresholdStore *deadband.ThresholdStore
	filter         *deadband.FilterService
	bufStore       *storage.BufferStore
	cncMgr         *pool.CNCManager
	publisher      *mqtt.Publisher
	apiServer      *api.APIServer
	mu             sync.RWMutex
	running        bool
}

func New(cfg *config.Config) (*Gateway, error) {
	telemetry := make(chan pool.TelemetryData, 10000)

	thresholdStore := deadband.NewThresholdStore(0.005)

	filter := deadband.NewFilterService(thresholdStore, telemetry)

	bufStore, err := storage.NewBufferStore(cfg.SQLite, filter.Output())
	if err != nil {
		return nil, err
	}

	cncMgr := pool.NewCNCManager(cfg, telemetry)
	publisher := mqtt.NewPublisher(cfg.MQTT, bufStore, bufStore.BufferedChannel())
	apiServer := api.NewAPIServer(":8080", thresholdStore)

	return &Gateway{
		cfg:            cfg,
		telemetry:      telemetry,
		thresholdStore: thresholdStore,
		filter:         filter,
		bufStore:       bufStore,
		cncMgr:         cncMgr,
		publisher:      publisher,
		apiServer:      apiServer,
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

	g.filter.Start()
	log.Println("Deadband filter service started (default 0.5% change threshold)")

	g.bufStore.Start()
	log.Println("SQLite buffer store started")

	g.cncMgr.Start()
	log.Printf("CNC Manager started with %d configured machines", len(g.cfg.CNCList))

	if err := g.publisher.Start(); err != nil {
		log.Printf("MQTT publisher start warning: %v", err)
	} else {
		log.Println("MQTT publisher started")
	}

	if err := g.apiServer.Start(); err != nil {
		log.Printf("API server start warning: %v", err)
	} else {
		log.Println("REST API server started on :8080")
		log.Println("  PUT    /api/v1/deadband/{cncId}/{pointName} - update deadband threshold")
		log.Println("  GET    /api/v1/deadband/{cncId}/{pointName} - get deadband threshold")
		log.Println("  DELETE /api/v1/deadband/{cncId}/{pointName} - reset to default")
		log.Println("  GET    /api/v1/deadband - list all custom thresholds")
		log.Println("  GET    /api/v1/health - health check")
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

	log.Println("Stopping API server...")
	g.apiServer.Stop()

	log.Println("Stopping CNC Manager...")
	g.cncMgr.Stop()

	log.Println("Stopping deadband filter...")
	g.filter.Stop()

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

func (g *Gateway) ThresholdStore() *deadband.ThresholdStore {
	return g.thresholdStore
}
