package api

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"cnc-modbus-gateway/internal/deadband"
)

type DeadbandRequest struct {
	Type          string  `json:"type"`
	Value         float64 `json:"value"`
	MaxSilentSec  int     `json:"max_silent_sec"`
	Enabled       bool    `json:"enabled"`
}

type DeadbandResponse struct {
	CNCID         string  `json:"cnc_id"`
	PointName     string  `json:"point_name"`
	Type          string  `json:"type"`
	Value         float64 `json:"value"`
	MaxSilentSec  int     `json:"max_silent_sec"`
	Enabled       bool    `json:"enabled"`
	IsDefault     bool    `json:"is_default"`
}

type APIServer struct {
	store      *deadband.ThresholdStore
	server     *http.Server
	addr       string
	mux        *http.ServeMux
}

func NewAPIServer(addr string, store *deadband.ThresholdStore) *APIServer {
	s := &APIServer{
		store: store,
		addr:  addr,
		mux:   http.NewServeMux(),
	}
	s.routes()
	return s
}

func (s *APIServer) routes() {
	s.mux.HandleFunc("/api/v1/deadband/", s.handleDeadband)
	s.mux.HandleFunc("/api/v1/deadband", s.handleListDeadband)
	s.mux.HandleFunc("/health", s.handleHealth)
	s.mux.HandleFunc("/api/v1/health", s.handleHealth)
}

func (s *APIServer) handleDeadband(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/deadband/")
	parts := strings.SplitN(path, "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		http.Error(w, `{"error":"invalid path, expected /api/v1/deadband/{cncId}/{pointName}"}`, http.StatusBadRequest)
		return
	}
	cncID := parts[0]
	pointName := parts[1]

	switch r.Method {
	case http.MethodPut:
		s.handlePutDeadband(w, r, cncID, pointName)
	case http.MethodGet:
		s.handleGetDeadband(w, r, cncID, pointName)
	case http.MethodDelete:
		s.handleDeleteDeadband(w, r, cncID, pointName)
	default:
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
	}
}

func (s *APIServer) handlePutDeadband(w http.ResponseWriter, r *http.Request, cncID, pointName string) {
	var req DeadbandRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid JSON body"}`, http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	if req.Value < 0 {
		http.Error(w, `{"error":"value must be >= 0"}`, http.StatusBadRequest)
		return
	}

	threshType := deadband.ThresholdType(strings.ToLower(req.Type))
	if threshType != deadband.ThresholdPercent && threshType != deadband.ThresholdAbsolute {
		http.Error(w, `{"error":"type must be 'percent' or 'absolute'"}`, http.StatusBadRequest)
		return
	}

	if threshType == deadband.ThresholdPercent && (req.Value > 1 || req.Value < 0) {
		http.Error(w, `{"error":"percent value must be between 0 and 1"}`, http.StatusBadRequest)
		return
	}

	var maxSilent time.Duration
	if req.MaxSilentSec > 0 {
		maxSilent = time.Duration(req.MaxSilentSec) * time.Second
	} else {
		def := s.store.GetDefault()
		maxSilent = def.MaxSilentTime
	}

	thresh := &deadband.PointThreshold{
		Type:          threshType,
		Value:         req.Value,
		MaxSilentTime: maxSilent,
		Enabled:       req.Enabled,
	}
	s.store.Set(cncID, pointName, thresh)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":  "ok",
		"message": "deadband threshold updated successfully",
		"cnc_id":  cncID,
		"point":   pointName,
		"config":  thresh,
	})
}

func (s *APIServer) handleGetDeadband(w http.ResponseWriter, r *http.Request, cncID, pointName string) {
	thresh := s.store.Get(cncID, pointName)

	_, hasCustom := s.store.GetAll()[cncID]
	isDefault := true
	if hasCustom {
		if _, hasPoint := s.store.GetAll()[cncID][pointName]; hasPoint {
			isDefault = false
		}
	}

	resp := DeadbandResponse{
		CNCID:        cncID,
		PointName:    pointName,
		Type:         string(thresh.Type),
		Value:        thresh.Value,
		MaxSilentSec: int(thresh.MaxSilentTime / time.Second),
		Enabled:      thresh.Enabled,
		IsDefault:    isDefault,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (s *APIServer) handleDeleteDeadband(w http.ResponseWriter, r *http.Request, cncID, pointName string) {
	s.store.Delete(cncID, pointName)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":  "ok",
		"message": "custom deadband removed, will use default",
	})
}

func (s *APIServer) handleListDeadband(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
		return
	}
	all := s.store.GetAll()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(all)
}

func (s *APIServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":    "healthy",
		"timestamp": time.Now().Unix(),
	})
}

func (s *APIServer) Start() error {
	s.server = &http.Server{
		Addr:         s.addr,
		Handler:      s.mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}
	go func() {
		if err := s.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			panic(err)
		}
	}()
	return nil
}

func (s *APIServer) Stop() error {
	if s.server != nil {
		return s.server.Close()
	}
	return nil
}
