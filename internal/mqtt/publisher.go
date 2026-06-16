package mqtt

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"sync/atomic"
	"time"

	mqttlib "github.com/eclipse/paho.mqtt.golang"

	"cnc-modbus-gateway/internal/config"
	"cnc-modbus-gateway/internal/pool"
	"cnc-modbus-gateway/internal/storage"
)

const (
	republishBatchSize    = 100
	republishBatchMaxWait = 3 * time.Second
	republishLoopInterval = 50 * time.Millisecond
	republishIdleInterval = 2 * time.Second
)

type Publisher struct {
	cfg           config.MQTTConfig
	client        mqttlib.Client
	store         *storage.BufferStore
	inCh          <-chan pool.TelemetryData
	wg            sync.WaitGroup
	ctx           context.Context
	cancel        context.CancelFunc
	mu            sync.RWMutex
	connected     bool
	repubRunning  int32
}

func NewPublisher(cfg config.MQTTConfig, store *storage.BufferStore, inCh <-chan pool.TelemetryData) *Publisher {
	return &Publisher{
		cfg:   cfg,
		store: store,
		inCh:  inCh,
	}
}

func (p *Publisher) connect() error {
	opts := mqttlib.NewClientOptions()
	opts.AddBroker(p.cfg.Broker)
	opts.SetClientID(p.cfg.ClientID)
	if p.cfg.Username != "" {
		opts.SetUsername(p.cfg.Username)
	}
	if p.cfg.Password != "" {
		opts.SetPassword(p.cfg.Password)
	}
	opts.SetAutoReconnect(true)
	opts.SetConnectRetry(true)
	opts.SetConnectRetryInterval(5 * time.Second)
	opts.SetMaxReconnectInterval(30 * time.Second)
	opts.SetKeepAlive(30 * time.Second)
	opts.SetPingTimeout(10 * time.Second)
	opts.SetCleanSession(true)
	opts.SetOrderMatters(false)

	opts.OnConnect = func(c mqttlib.Client) {
		p.mu.Lock()
		p.connected = true
		p.mu.Unlock()
		log.Printf("MQTT connected to %s", p.cfg.Broker)
		if p.store != nil {
			p.store.SetOnline(true)
		}
		p.startRepublishIfNeeded()
	}

	opts.OnConnectionLost = func(c mqttlib.Client, err error) {
		p.mu.Lock()
		p.connected = false
		p.mu.Unlock()
		log.Printf("MQTT connection lost: %v", err)
		if p.store != nil {
			p.store.SetOnline(false)
		}
	}

	p.client = mqttlib.NewClient(opts)
	token := p.client.Connect()
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer waitCancel()
	done := make(chan struct{})
	go func() {
		token.Wait()
		close(done)
	}()
	select {
	case <-done:
		return token.Error()
	case <-waitCtx.Done():
		return context.DeadlineExceeded
	}
}

func (p *Publisher) Start() error {
	if err := p.connect(); err != nil {
		if p.store != nil {
			p.store.SetOnline(false)
		}
		log.Printf("MQTT initial connect failed (will retry in background): %v", err)
	}

	p.ctx, p.cancel = context.WithCancel(context.Background())
	p.wg.Add(1)
	go p.publishLoop()
	return nil
}

func (p *Publisher) publishLoop() {
	defer p.wg.Done()
	for {
		select {
		case <-p.ctx.Done():
			return
		case data, ok := <-p.inCh:
			if !ok {
				return
			}
			p.publishOne(data)
		}
	}
}

func (p *Publisher) publishOne(data pool.TelemetryData) {
	if !p.IsConnected() {
		return
	}

	payload, err := json.Marshal(data)
	if err != nil {
		log.Printf("marshal telemetry for mqtt failed: %v", err)
		return
	}

	topic := p.cfg.Topic + "/" + data.CNCID
	token := p.client.Publish(topic, p.cfg.QoS, false, payload)
	go func(d pool.TelemetryData, t string, tk mqttlib.Token) {
		done := make(chan struct{})
		go func() {
			tk.Wait()
			close(done)
		}()
		waitCtx, waitCancel := context.WithTimeout(p.ctx, 10*time.Second)
		defer waitCancel()
		select {
		case <-done:
			if tk.Error() != nil {
				log.Printf("MQTT publish to %s failed: %v, fallback to local store", t, tk.Error())
				if p.store != nil {
					_ = p.store.InsertBatch([]pool.TelemetryData{d})
				}
			}
		case <-waitCtx.Done():
			log.Printf("MQTT publish to %s timeout, fallback to local store", t)
			if p.store != nil {
				_ = p.store.InsertBatch([]pool.TelemetryData{d})
			}
		}
	}(data, topic, token)
}

func (p *Publisher) startRepublishIfNeeded() {
	if !atomic.CompareAndSwapInt32(&p.repubRunning, 0, 1) {
		return
	}
	p.wg.Add(1)
	go p.republishLoop()
}

func (p *Publisher) republishLoop() {
	defer func() {
		atomic.StoreInt32(&p.repubRunning, 0)
		p.wg.Done()
	}()

	idleRounds := 0
	for {
		if !p.IsConnected() {
			log.Println("MQTT disconnected, stopping republish loop")
			return
		}
		select {
		case <-p.ctx.Done():
			return
		default:
		}

		rows, err := p.store.FetchUnpublished(republishBatchSize)
		if err != nil {
			log.Printf("republish: fetch unpublished failed: %v", err)
			time.Sleep(republishIdleInterval)
			continue
		}
		if len(rows) == 0 {
			idleRounds++
			if idleRounds >= 3 {
				log.Println("republish: all historical data drained, exiting republish loop")
				return
			}
			time.Sleep(republishIdleInterval)
			continue
		}
		idleRounds = 0

		p.republishBatch(rows)
		time.Sleep(republishLoopInterval)
	}
}

func (p *Publisher) republishBatch(rows []pool.TelemetryData) {
	failed := make([]pool.TelemetryData, 0, len(rows))
	var mu sync.Mutex
	var wg sync.WaitGroup

	sem := make(chan struct{}, 16)
	deadline := time.Now().Add(republishBatchMaxWait)

	for i := range rows {
		d := rows[i]
		if time.Now().After(deadline) {
			mu.Lock()
			failed = append(failed, rows[i:]...)
			mu.Unlock()
			break
		}
		wg.Add(1)
		select {
		case sem <- struct{}{}:
		case <-time.After(time.Until(deadline)):
			mu.Lock()
			failed = append(failed, d)
			mu.Unlock()
			wg.Done()
			continue
		case <-p.ctx.Done():
			wg.Done()
			mu.Lock()
			failed = append(failed, rows[i:]...)
			mu.Unlock()
			return
		}

		go func(d pool.TelemetryData) {
			defer wg.Done()
			defer func() { <-sem }()

			payload, err := json.Marshal(d)
			if err != nil {
				mu.Lock()
				failed = append(failed, d)
				mu.Unlock()
				return
			}
			topic := p.cfg.Topic + "/" + d.CNCID
			token := p.client.Publish(topic, p.cfg.QoS, false, payload)

			pubDone := make(chan struct{})
			go func() {
				token.Wait()
				close(pubDone)
			}()
			remain := time.Until(deadline)
			if remain <= 0 {
				remain = 500 * time.Millisecond
			}
			pubCtx, pubCancel := context.WithTimeout(p.ctx, remain)
			defer pubCancel()
			select {
			case <-pubDone:
				if token.Error() != nil {
					mu.Lock()
					failed = append(failed, d)
					mu.Unlock()
				}
			case <-pubCtx.Done():
				mu.Lock()
				failed = append(failed, d)
				mu.Unlock()
			}
		}(d)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	remain := time.Until(deadline)
	if remain <= 0 {
		remain = 500 * time.Millisecond
	}
	select {
	case <-done:
	case <-time.After(remain):
	}

	if len(failed) > 0 {
		log.Printf("republish: %d of %d messages failed, will retry", len(failed), len(rows))
		_ = p.store.InsertBatch(failed)
	} else {
		log.Printf("republish: batch %d messages succeeded", len(rows))
	}
}

func (p *Publisher) IsConnected() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.connected && p.client != nil && p.client.IsConnectionOpen()
}

func (p *Publisher) Stop() {
	if p.cancel != nil {
		p.cancel()
	}
	p.wg.Wait()
	if p.client != nil {
		p.client.Disconnect(500)
	}
}
