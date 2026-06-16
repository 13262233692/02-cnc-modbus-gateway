package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"sync"
	"time"

	"cnc-modbus-gateway/internal/config"
	"cnc-modbus-gateway/internal/pool"

	_ "modernc.org/sqlite"
)

type BufferStore struct {
	db       *sql.DB
	cfg      config.SQLiteConfig
	inCh     <-chan pool.TelemetryData
	bufCh    chan pool.TelemetryData
	wg       sync.WaitGroup
	ctx      context.Context
	cancel   context.CancelFunc
	mu       sync.RWMutex
	online   bool
}

func NewBufferStore(cfg config.SQLiteConfig, inCh <-chan pool.TelemetryData) (*BufferStore, error) {
	db, err := sql.Open("sqlite", cfg.Path)
	if err != nil {
		return nil, err
	}
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	s := &BufferStore{
		db:     db,
		cfg:    cfg,
		inCh:   inCh,
		bufCh:  make(chan pool.TelemetryData, 10000),
		online: true,
	}
	if err := s.initSchema(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *BufferStore) initSchema() error {
	schema := `
	CREATE TABLE IF NOT EXISTS telemetry (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		cnc_id TEXT NOT NULL,
		cnc_name TEXT,
		cnc_model TEXT,
		timestamp INTEGER NOT NULL,
		payload BLOB NOT NULL,
		published INTEGER DEFAULT 0
	);
	CREATE INDEX IF NOT EXISTS idx_telemetry_timestamp ON telemetry(timestamp);
	CREATE INDEX IF NOT EXISTS idx_telemetry_published ON telemetry(published);
	`
	_, err := s.db.Exec(schema)
	return err
}

func (s *BufferStore) Start() {
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.wg.Add(2)
	go s.dispatcher()
	go s.flushLoop()
}

func (s *BufferStore) dispatcher() {
	defer s.wg.Done()
	for {
		select {
		case <-s.ctx.Done():
			return
		case data, ok := <-s.inCh:
			if !ok {
				return
			}
			s.mu.RLock()
			online := s.online
			s.mu.RUnlock()

			if !online {
				s.insertOne(data)
			} else {
				select {
				case s.bufCh <- data:
				default:
					s.insertOne(data)
				}
			}
		}
	}
}

func (s *BufferStore) flushLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(s.cfg.FlushPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			s.pruneOldRows()
			return
		case <-ticker.C:
			s.pruneOldRows()
		}
	}
}

func (s *BufferStore) insertOne(data pool.TelemetryData) {
	payload, err := json.Marshal(data)
	if err != nil {
		log.Printf("marshal telemetry failed: %v", err)
		return
	}
	_, err = s.db.Exec(`INSERT INTO telemetry(cnc_id, cnc_name, cnc_model, timestamp, payload, published) VALUES(?,?,?,?,?,0)`,
		data.CNCID, data.CNCName, data.CNCModel, data.Timestamp, payload)
	if err != nil {
		log.Printf("insert telemetry failed: %v", err)
	}
}

func (s *BufferStore) InsertBatch(data []pool.TelemetryData) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.Prepare(`INSERT INTO telemetry(cnc_id, cnc_name, cnc_model, timestamp, payload, published) VALUES(?,?,?,?,?,0)`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, d := range data {
		payload, err := json.Marshal(d)
		if err != nil {
			return err
		}
		if _, err := stmt.Exec(d.CNCID, d.CNCName, d.CNCModel, d.Timestamp, payload); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *BufferStore) FetchUnpublished(limit int) ([]pool.TelemetryData, error) {
	rows, err := s.db.Query(`SELECT id, payload FROM telemetry WHERE published = 0 ORDER BY timestamp ASC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []pool.TelemetryData
	var ids []int64
	for rows.Next() {
		var id int64
		var payload []byte
		if err := rows.Scan(&id, &payload); err != nil {
			return result, err
		}
		var data pool.TelemetryData
		if err := json.Unmarshal(payload, &data); err != nil {
			log.Printf("unmarshal telemetry failed: %v", err)
			continue
		}
		result = append(result, data)
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return result, err
	}

	if len(ids) > 0 {
		s.markPublished(ids)
	}
	return result, nil
}

func (s *BufferStore) markPublished(ids []int64) {
	if len(ids) == 0 {
		return
	}
	tx, err := s.db.Begin()
	if err != nil {
		log.Printf("begin mark published tx failed: %v", err)
		return
	}
	defer tx.Rollback()

	stmt, err := tx.Prepare(`UPDATE telemetry SET published = 1 WHERE id = ?`)
	if err != nil {
		log.Printf("prepare mark published stmt failed: %v", err)
		return
	}
	defer stmt.Close()

	for _, id := range ids {
		if _, err := stmt.Exec(id); err != nil {
			log.Printf("mark published failed: %v", err)
		}
	}
	tx.Commit()
}

func (s *BufferStore) pruneOldRows() {
	row := s.db.QueryRow(`SELECT COUNT(*) FROM telemetry`)
	var count int
	if err := row.Scan(&count); err != nil {
		return
	}
	if count > s.cfg.MaxRows {
		remove := count - s.cfg.MaxRows
		_, err := s.db.Exec(`DELETE FROM telemetry WHERE id IN (SELECT id FROM telemetry ORDER BY timestamp ASC LIMIT ?)`, remove)
		if err != nil {
			log.Printf("prune old rows failed: %v", err)
		}
	}
}

func (s *BufferStore) SetOnline(online bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.online = online
}

func (s *BufferStore) IsOnline() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.online
}

func (s *BufferStore) UnpublishedCount() (int64, error) {
	var count int64
	err := s.db.QueryRow(`SELECT COUNT(*) FROM telemetry WHERE published = 0`).Scan(&count)
	return count, err
}

func (s *BufferStore) BufferedChannel() <-chan pool.TelemetryData {
	return s.bufCh
}

func (s *BufferStore) Stop() {
	if s.cancel != nil {
		s.cancel()
	}
	s.wg.Wait()
	if s.db != nil {
		s.db.Close()
	}
}
