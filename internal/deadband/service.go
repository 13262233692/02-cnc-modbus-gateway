package deadband

import (
	"context"
	"log"
	"sync"

	"cnc-modbus-gateway/internal/pool"
)

type FilterService struct {
	store     *ThresholdStore
	engine    *FilterEngine
	inCh      <-chan pool.TelemetryData
	outCh     chan pool.TelemetryData
	wg        sync.WaitGroup
	ctx       context.Context
	cancel    context.CancelFunc
	mu        sync.Mutex
	running   bool
}

func NewFilterService(store *ThresholdStore, inCh <-chan pool.TelemetryData) *FilterService {
	return &FilterService{
		store:  store,
		engine: NewFilterEngine(store),
		inCh:   inCh,
		outCh:  make(chan pool.TelemetryData, 10000),
	}
}

func (s *FilterService) Start() {
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return
	}
	s.running = true
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.wg.Add(1)
	s.mu.Unlock()
	go s.filterLoop()
}

func (s *FilterService) filterLoop() {
	defer s.wg.Done()
	for {
		select {
		case <-s.ctx.Done():
			return
		case data, ok := <-s.inCh:
			if !ok {
				return
			}
			s.process(&data)
		}
	}
}

func (s *FilterService) process(data *pool.TelemetryData) {
	filtered := make(map[string]interface{})
	units := make(map[string]string)

	for name, val := range data.Values {
		floatVal, ok := toFloat64(val)
		if !ok {
			filtered[name] = val
			if data.Units != nil {
				if u, ok := data.Units[name]; ok {
					units[name] = u
				}
			}
			continue
		}

		report, _ := s.engine.ShouldReport(data.CNCID, name, floatVal, data.Timestamp)
		if report {
			filtered[name] = val
			if data.Units != nil {
				if u, ok := data.Units[name]; ok {
					units[name] = u
				}
			}
		}
	}

	if len(filtered) == 0 {
		return
	}

	out := pool.TelemetryData{
		CNCID:     data.CNCID,
		CNCName:   data.CNCName,
		CNCModel:  data.CNCModel,
		Timestamp: data.Timestamp,
		Values:    filtered,
		Units:     units,
	}

	select {
	case s.outCh <- out:
	case <-s.ctx.Done():
	default:
		log.Printf("deadband filter output channel full, dropping data for %s", data.CNCID)
	}
}

func (s *FilterService) Output() <-chan pool.TelemetryData {
	return s.outCh
}

func (s *FilterService) Store() *ThresholdStore {
	return s.store
}

func (s *FilterService) Stop() {
	s.mu.Lock()
	if !s.running {
		s.mu.Unlock()
		return
	}
	s.running = false
	if s.cancel != nil {
		s.cancel()
	}
	s.mu.Unlock()
	s.wg.Wait()
	close(s.outCh)
}

func toFloat64(v interface{}) (float64, bool) {
	switch x := v.(type) {
	case float32:
		return float64(x), true
	case float64:
		return x, true
	case int:
		return float64(x), true
	case int16:
		return float64(x), true
	case int32:
		return float64(x), true
	case int64:
		return float64(x), true
	case uint:
		return float64(x), true
	case uint16:
		return float64(x), true
	case uint32:
		return float64(x), true
	case uint64:
		return float64(x), true
	default:
		return 0, false
	}
}
