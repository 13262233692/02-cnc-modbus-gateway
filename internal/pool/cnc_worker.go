package pool

import (
	"context"
	"log"
	"sync"
	"time"

	"cnc-modbus-gateway/internal/config"
	"cnc-modbus-gateway/internal/modbus"
)

type TelemetryData struct {
	CNCID       string                 `json:"cnc_id"`
	CNCName     string                 `json:"cnc_name"`
	CNCModel    string                 `json:"cnc_model"`
	Timestamp   int64                  `json:"timestamp"`
	Values      map[string]interface{} `json:"values"`
	Units       map[string]string      `json:"units,omitempty"`
}

type CNCWorker struct {
	cfg        config.CNCConfig
	client     *modbus.Client
	pool       *Pool
	outCh      chan<- TelemetryData
	wg         sync.WaitGroup
	ctx        context.Context
	cancel     context.CancelFunc
	mu         sync.RWMutex
	connected  bool
	lastError  error
}

func NewCNCWorker(cfg config.CNCConfig, pool *Pool, outCh chan<- TelemetryData) *CNCWorker {
	return &CNCWorker{
		cfg:   cfg,
		pool:  pool,
		outCh: outCh,
	}
}

func (w *CNCWorker) Start() {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.ctx, w.cancel = context.WithCancel(context.Background())
	w.wg.Add(1)
	go w.run()
}

func (w *CNCWorker) run() {
	defer w.wg.Done()

	w.client = modbus.NewClient(w.cfg.Host, w.cfg.Port)
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-w.ctx.Done():
			w.client.Close()
			return
		case <-ticker.C:
			if !w.client.IsConnected() {
				w.tryConnect()
				continue
			}
			if !w.pool.Submit(func() { w.pollOnce() }) {
			}
		}
	}
}

func (w *CNCWorker) tryConnect() {
	w.mu.Lock()
	defer w.mu.Unlock()

	err := w.client.Connect()
	if err != nil {
		w.lastError = err
		w.connected = false
		log.Printf("CNC %s connect failed: %v, will retry...", w.cfg.ID, err)
		return
	}
	w.connected = true
	w.lastError = nil
	log.Printf("CNC %s connected", w.cfg.ID)
}

func (w *CNCWorker) pollOnce() {
	if w.ctx.Err() != nil {
		return
	}

	values := make(map[string]interface{})
	units := make(map[string]string)

	for _, reg := range w.cfg.RegisterMap {
		regs, err := w.client.ReadHoldingRegisters(w.cfg.SlaveID, reg.Address, reg.Quantity)
		if err != nil {
			w.mu.Lock()
			w.lastError = err
			w.mu.Unlock()
			log.Printf("CNC %s read register %s failed: %v", w.cfg.ID, reg.Name, err)
			w.client.Close()
			return
		}

		data := modbus.RegistersToBytes(regs)
		val, err := modbus.ConvertValue(data, reg.DataType, reg.ByteOrder)
		if err != nil {
			log.Printf("CNC %s convert value %s failed: %v", w.cfg.ID, reg.Name, err)
			continue
		}
		values[reg.Name] = val
		if reg.Unit != "" {
			units[reg.Name] = reg.Unit
		}
	}

	if len(values) == 0 {
		return
	}

	data := TelemetryData{
		CNCID:     w.cfg.ID,
		CNCName:   w.cfg.Name,
		CNCModel:  w.cfg.Model,
		Timestamp: time.Now().UnixNano() / int64(time.Millisecond),
		Values:    values,
		Units:     units,
	}

	select {
	case w.outCh <- data:
	case <-w.ctx.Done():
	default:
	}
}

func (w *CNCWorker) Stop() {
	w.mu.Lock()
	if w.cancel != nil {
		w.cancel()
	}
	w.mu.Unlock()
	w.wg.Wait()
}

func (w *CNCWorker) Status() (connected bool, lastErr error) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.connected, w.lastError
}

type CNCManager struct {
	cfg     *config.Config
	pool    *Pool
	workers map[string]*CNCWorker
	outCh   chan TelemetryData
	mu      sync.RWMutex
}

func NewCNCManager(cfg *config.Config, outCh chan TelemetryData) *CNCManager {
	pool := NewPool(cfg.PoolSize)
	return &CNCManager{
		cfg:     cfg,
		pool:    pool,
		workers: make(map[string]*CNCWorker),
		outCh:   outCh,
	}
}

func (m *CNCManager) Start() {
	m.pool.Start()
	for _, cncCfg := range m.cfg.CNCList {
		worker := NewCNCWorker(cncCfg, m.pool, m.outCh)
		m.mu.Lock()
		m.workers[cncCfg.ID] = worker
		m.mu.Unlock()
		worker.Start()
	}
}

func (m *CNCManager) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, w := range m.workers {
		w.Stop()
		delete(m.workers, id)
	}
	m.pool.Stop()
}

func (m *CNCManager) WorkerStatus() map[string]bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	status := make(map[string]bool)
	for id, w := range m.workers {
		connected, _ := w.Status()
		status[id] = connected
	}
	return status
}

func (m *CNCManager) Pool() *Pool {
	return m.pool
}
