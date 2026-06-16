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

const (
	defaultBusyTimeoutMs = 5000
	defaultLockTimeout   = 4 * time.Second
	writeQueueSize       = 50000
)

type writeOp struct {
	kind      int
	payload   interface{}
	respCh    chan error
}

const (
	opInsertOne = iota
	opInsertBatch
	opMarkPublished
	opPruneRows
)

type BufferStore struct {
	writeDB  *sql.DB
	readDB   *sql.DB
	cfg      config.SQLiteConfig
	inCh     <-chan pool.TelemetryData
	bufCh    chan pool.TelemetryData
	writeQ   chan writeOp
	wg       sync.WaitGroup
	ctx      context.Context
	cancel   context.CancelFunc
	mu       sync.RWMutex
	online   bool
}

func NewBufferStore(cfg config.SQLiteConfig, inCh <-chan pool.TelemetryData) (*BufferStore, error) {
	dsn := cfg.Path + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(" + itoa(defaultBusyTimeoutMs) + ")&_pragma=synchronous(NORMAL)&_pragma=cache_size(-20000)&_pragma=temp_store(MEMORY)"

	writeDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	writeDB.SetMaxOpenConns(1)
	writeDB.SetMaxIdleConns(1)
	writeDB.SetConnMaxLifetime(0)
	if err := writeDB.Ping(); err != nil {
		writeDB.Close()
		return nil, err
	}

	readDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		writeDB.Close()
		return nil, err
	}
	readDB.SetMaxOpenConns(4)
	readDB.SetMaxIdleConns(4)
	readDB.SetConnMaxLifetime(time.Hour)
	if err := readDB.Ping(); err != nil {
		writeDB.Close()
		readDB.Close()
		return nil, err
	}

	s := &BufferStore{
		writeDB: writeDB,
		readDB:  readDB,
		cfg:     cfg,
		inCh:    inCh,
		bufCh:   make(chan pool.TelemetryData, 10000),
		writeQ:  make(chan writeOp, writeQueueSize),
		online:  true,
	}
	if err := s.initSchema(); err != nil {
		writeDB.Close()
		readDB.Close()
		return nil, err
	}
	return s, nil
}

func (s *BufferStore) initSchema() error {
	ctx, cancel := context.WithTimeout(context.Background(), defaultLockTimeout)
	defer cancel()

	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmts := []string{
		`CREATE TABLE IF NOT EXISTS telemetry (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			cnc_id TEXT NOT NULL,
			cnc_name TEXT,
			cnc_model TEXT,
			timestamp INTEGER NOT NULL,
			payload BLOB NOT NULL,
			published INTEGER DEFAULT 0
		)`,
		`CREATE INDEX IF NOT EXISTS idx_telemetry_timestamp ON telemetry(timestamp)`,
		`CREATE INDEX IF NOT EXISTS idx_telemetry_published_ts ON telemetry(published, timestamp)`,
	}
	for _, stmt := range stmts {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *BufferStore) Start() {
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.wg.Add(4)
	go s.dispatcher()
	go s.writeLoop()
	go s.flushLoop()
	go s.walCheckpointLoop()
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
				s.enqueueInsert(data)
			} else {
				select {
				case s.bufCh <- data:
				default:
					s.enqueueInsert(data)
				}
			}
		}
	}
}

func (s *BufferStore) writeLoop() {
	defer s.wg.Done()

	insertBatch := make([]pool.TelemetryData, 0, 256)
	markIDs := make([]int64, 0, 512)
	flushTicker := time.NewTicker(20 * time.Millisecond)
	defer flushTicker.Stop()

	var pendingPrune bool

	doFlush := func() {
		if len(insertBatch) > 0 {
			s.doInsertBatchTx(insertBatch)
			insertBatch = insertBatch[:0]
		}
		if len(markIDs) > 0 {
			s.doMarkPublishedTx(markIDs)
			markIDs = markIDs[:0]
		}
		if pendingPrune {
			s.doPruneRowsTx()
			pendingPrune = false
		}
	}

	for {
		select {
		case <-s.ctx.Done():
			doFlush()
			return
		case <-flushTicker.C:
			doFlush()
		case op, ok := <-s.writeQ:
			if !ok {
				doFlush()
				return
			}
			switch op.kind {
			case opInsertOne:
				insertBatch = append(insertBatch, op.payload.(pool.TelemetryData))
				if len(insertBatch) >= 256 {
					s.doInsertBatchTx(insertBatch)
					insertBatch = insertBatch[:0]
				}
				if op.respCh != nil {
					op.respCh <- nil
				}
			case opInsertBatch:
				doFlush()
				s.doInsertBatchTx(op.payload.([]pool.TelemetryData))
				if op.respCh != nil {
					op.respCh <- nil
				}
			case opMarkPublished:
				markIDs = append(markIDs, op.payload.([]int64)...)
				if len(markIDs) >= 512 {
					s.doMarkPublishedTx(markIDs)
					markIDs = markIDs[:0]
				}
				if op.respCh != nil {
					op.respCh <- nil
				}
			case opPruneRows:
				pendingPrune = true
			}
		}
	}
}

func (s *BufferStore) enqueueInsert(data pool.TelemetryData) {
	select {
	case s.writeQ <- writeOp{kind: opInsertOne, payload: data}:
	default:
		log.Printf("storage write queue full, dropping telemetry for %s", data.CNCID)
	}
}

func (s *BufferStore) doInsertBatchTx(batch []pool.TelemetryData) {
	if len(batch) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, defaultLockTimeout)
	defer cancel()

	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		log.Printf("begin insert tx failed: %v", err)
		return
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx,
		`INSERT INTO telemetry(cnc_id, cnc_name, cnc_model, timestamp, payload, published) VALUES(?,?,?,?,?,0)`)
	if err != nil {
		log.Printf("prepare insert stmt failed: %v", err)
		return
	}
	defer stmt.Close()

	for i := range batch {
		d := &batch[i]
		payload, err := json.Marshal(d)
		if err != nil {
			continue
		}
		if _, err := stmt.ExecContext(ctx, d.CNCID, d.CNCName, d.CNCModel, d.Timestamp, payload); err != nil {
			log.Printf("insert row failed: %v", err)
			break
		}
	}
	if err := tx.Commit(); err != nil {
		log.Printf("commit insert tx failed: %v", err)
	}
}

func (s *BufferStore) doMarkPublishedTx(ids []int64) {
	if len(ids) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, defaultLockTimeout)
	defer cancel()

	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		log.Printf("begin mark tx failed: %v", err)
		return
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, `UPDATE telemetry SET published = 1 WHERE id = ?`)
	if err != nil {
		log.Printf("prepare mark stmt failed: %v", err)
		return
	}
	defer stmt.Close()

	for _, id := range ids {
		if _, err := stmt.ExecContext(ctx, id); err != nil {
			log.Printf("mark id %d failed: %v", id, err)
		}
	}
	if err := tx.Commit(); err != nil {
		log.Printf("commit mark tx failed: %v", err)
	}
}

func (s *BufferStore) doPruneRowsTx() {
	ctx, cancel := context.WithTimeout(s.ctx, defaultLockTimeout)
	defer cancel()

	var count int
	if err := s.readDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM telemetry`).Scan(&count); err != nil {
		return
	}
	if count <= s.cfg.MaxRows {
		return
	}
	remove := count - s.cfg.MaxRows
	if remove > 5000 {
		remove = 5000
	}

	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		log.Printf("begin prune tx failed: %v", err)
		return
	}
	defer tx.Rollback()

	_, err = tx.ExecContext(ctx,
		`DELETE FROM telemetry WHERE id IN (SELECT id FROM telemetry ORDER BY timestamp ASC LIMIT ?)`, remove)
	if err != nil {
		log.Printf("prune rows failed: %v", err)
		return
	}
	if err := tx.Commit(); err != nil {
		log.Printf("commit prune tx failed: %v", err)
	}
}

func (s *BufferStore) flushLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(s.cfg.FlushPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			select {
			case s.writeQ <- writeOp{kind: opPruneRows}:
			default:
			}
		}
	}
}

func (s *BufferStore) walCheckpointLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, _ = s.writeDB.ExecContext(ctx, `PRAGMA wal_checkpoint(PASSIVE)`)
			cancel()
		}
	}
}

func (s *BufferStore) InsertBatch(data []pool.TelemetryData) error {
	if len(data) == 0 {
		return nil
	}
	respCh := make(chan error, 1)
	select {
	case s.writeQ <- writeOp{kind: opInsertBatch, payload: data, respCh: respCh}:
		select {
		case <-respCh:
			return nil
		case <-time.After(defaultLockTimeout + time.Second):
			return context.DeadlineExceeded
		}
	case <-time.After(2 * time.Second):
		log.Printf("InsertBatch enqueue timeout, dropping %d rows", len(data))
		return context.DeadlineExceeded
	}
}

func (s *BufferStore) FetchUnpublished(limit int) ([]pool.TelemetryData, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 200 {
		limit = 200
	}

	ctx, cancel := context.WithTimeout(s.ctx, defaultLockTimeout)
	defer cancel()

	rows, err := s.readDB.QueryContext(ctx,
		`SELECT id, payload FROM telemetry WHERE published = 0 ORDER BY timestamp ASC LIMIT ?`, limit)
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
			continue
		}
		var data pool.TelemetryData
		if err := json.Unmarshal(payload, &data); err != nil {
			continue
		}
		result = append(result, data)
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return result, err
	}
	rows.Close()

	if len(ids) > 0 {
		select {
		case s.writeQ <- writeOp{kind: opMarkPublished, payload: ids}:
		default:
			log.Printf("mark published enqueue full, %d ids will be re-fetched", len(ids))
			return result[:0], nil
		}
	}
	return result, nil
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
	ctx, cancel := context.WithTimeout(s.ctx, defaultLockTimeout)
	defer cancel()
	var count int64
	err := s.readDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM telemetry WHERE published = 0`).Scan(&count)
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
	if s.writeQ != nil {
		close(s.writeQ)
	}
	if s.writeDB != nil {
		s.writeDB.Close()
	}
	if s.readDB != nil {
		s.readDB.Close()
	}
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	neg := false
	if i < 0 {
		neg = true
		i = -i
	}
	var buf [20]byte
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = byte('0' + i%10)
		i /= 10
	}
	if neg {
		pos--
		buf[pos] = '-'
	}
	return string(buf[pos:])
}
