package deadband

import (
	"math"
	"sync"
	"sync/atomic"
	"time"
)

type ThresholdType string

const (
	ThresholdPercent  ThresholdType = "percent"
	ThresholdAbsolute ThresholdType = "absolute"
)

type PointThreshold struct {
	Type           ThresholdType `json:"type"`
	Value          float64       `json:"value"`
	MaxSilentTime  time.Duration `json:"max_silent_time"`
	Enabled        bool          `json:"enabled"`
}

type atomicThreshold struct {
	v atomic.Value
}

func (a *atomicThreshold) load() *PointThreshold {
	v := a.v.Load()
	if v == nil {
		return nil
	}
	return v.(*PointThreshold)
}

func (a *atomicThreshold) store(t *PointThreshold) {
	a.v.Store(t)
}

type ThresholdStore struct {
	defaultThresh *PointThreshold
	points        sync.Map
	mu            sync.RWMutex
}

func NewThresholdStore(defaultPercent float64) *ThresholdStore {
	if defaultPercent <= 0 {
		defaultPercent = 0.005
	}
	s := &ThresholdStore{
		defaultThresh: &PointThreshold{
			Type:          ThresholdPercent,
			Value:         defaultPercent,
			MaxSilentTime: 30 * time.Second,
			Enabled:       true,
		},
	}
	return s
}

func (s *ThresholdStore) SetDefault(thresh *PointThreshold) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.defaultThresh = thresh
}

func (s *ThresholdStore) GetDefault() *PointThreshold {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t := *s.defaultThresh
	return &t
}

func (s *ThresholdStore) Set(cncID, pointName string, thresh *PointThreshold) {
	key := cncID + "|" + pointName
	var at *atomicThreshold
	if v, ok := s.points.Load(key); ok {
		at = v.(*atomicThreshold)
	} else {
		at = &atomicThreshold{}
		s.points.Store(key, at)
	}
	at.store(thresh)
}

func (s *ThresholdStore) Get(cncID, pointName string) *PointThreshold {
	key := cncID + "|" + pointName
	if v, ok := s.points.Load(key); ok {
		if t := v.(*atomicThreshold).load(); t != nil {
			cp := *t
			return &cp
		}
	}
	return s.GetDefault()
}

func (s *ThresholdStore) GetAll() map[string]map[string]*PointThreshold {
	result := make(map[string]map[string]*PointThreshold)
	s.points.Range(func(k, v interface{}) bool {
		key := k.(string)
		thresh := v.(*atomicThreshold).load()
		if thresh == nil {
			return true
		}
		cp := *thresh
		for i := 0; i < len(key); i++ {
			if key[i] == '|' {
				cncID := key[:i]
				point := key[i+1:]
				if _, ok := result[cncID]; !ok {
					result[cncID] = make(map[string]*PointThreshold)
				}
				result[cncID][point] = &cp
				break
			}
		}
		return true
	})
	return result
}

func (s *ThresholdStore) Delete(cncID, pointName string) {
	key := cncID + "|" + pointName
	s.points.Delete(key)
}
