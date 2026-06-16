package deadband

import (
	"math"
	"time"
)

type PointState struct {
	LastValue     float64
	LastTimestamp int64
	LastReported  int64
}

type FilterEngine struct {
	store   *ThresholdStore
	states  map[string]*PointState
}

func NewFilterEngine(store *ThresholdStore) *FilterEngine {
	return &FilterEngine{
		store:  store,
		states: make(map[string]*PointState),
	}
}

func (e *FilterEngine) ShouldReport(cncID, pointName string, value float64, nowMs int64) (bool, *PointThreshold) {
	thresh := e.store.Get(cncID, pointName)
	if !thresh.Enabled {
		return true, thresh
	}

	key := cncID + "|" + pointName
	state, ok := e.states[key]
	if !ok {
		state = &PointState{}
		e.states[key] = state
		state.LastValue = value
		state.LastTimestamp = nowMs
		state.LastReported = nowMs
		return true, thresh
	}

	state.LastTimestamp = nowMs

	absDiff := math.Abs(value - state.LastValue)

	var exceeded bool
	switch thresh.Type {
	case ThresholdAbsolute:
		exceeded = absDiff > thresh.Value
	case ThresholdPercent:
		denom := math.Abs(state.LastValue)
		if denom < 1e-9 {
			exceeded = absDiff > 1e-9
		} else {
			ratio := absDiff / denom
			exceeded = ratio > thresh.Value
		}
	default:
		exceeded = true
	}

	if exceeded {
		state.LastValue = value
		state.LastReported = nowMs
		return true, thresh
	}

	if thresh.MaxSilentTime > 0 {
		silentMs := nowMs - state.LastReported
		if silentMs > int64(thresh.MaxSilentTime/time.Millisecond) {
			state.LastValue = value
			state.LastReported = nowMs
			return true, thresh
		}
	}

	return false, thresh
}

func (e *FilterEngine) Reset(cncID, pointName string) {
	key := cncID + "|" + pointName
	delete(e.states, key)
}

func (e *FilterEngine) ResetAll() {
	e.states = make(map[string]*PointState)
}
