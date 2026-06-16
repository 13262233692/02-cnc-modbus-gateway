package mqtt

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"time"

	mqttlib "github.com/eclipse/paho.mqtt.golang"

	"cnc-modbus-gateway/internal/config"
	"cnc-modbus-gateway/internal/pool"
	"cnc-modbus-gateway/internal/storage"
)

type Publisher struct {
	cfg       config.MQTTConfig
	client    mqttlib.Client
	store     *storage.BufferStore
	inCh      <-chan pool.TelemetryData
	wg        sync.WaitGroup
	ctx       context.Context
	cancel    context.CancelFunc
	mu        sync.RWMutex
	connected bool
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

	opts.OnConnect = func(c mqttlib.Client) {
		p.mu.Lock()
		p.connected = true
		p.mu.Unlock()
		log.Printf("MQTT connected to %s", p.cfg.Broker)
		if p.store != nil {
			p.store.SetOnline(true)
		}
		go p.republishBuffered()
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
	if token.Wait() && token.Error() != nil {
		return token.Error()
	}
	return nil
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
		if p.store != nil {
			return
		}
	}

	payload, err := json.Marshal(data)
	if err != nil {
		log.Printf("marshal telemetry for mqtt failed: %v", err)
		return
	}

	topic := p.cfg.Topic + "/" + data.CNCID
	token := p.client.Publish(topic, p.cfg.QoS, false, payload)
	go func() {
		if token.Wait() && token.Error() != nil {
			log.Printf("MQTT publish to %s failed: %v", topic, token.Error())
			if p.store != nil {
				p.store.InsertBatch([]pool.TelemetryData{data})
			}
		}
	}()
}

func (p *Publisher) republishBuffered() {
	if p.store == nil {
		return
	}
	for {
		if !p.IsConnected() {
			return
		}
		rows, err := p.store.FetchUnpublished(500)
		if err != nil {
			log.Printf("fetch unpublished failed: %v", err)
			return
		}
		if len(rows) == 0 {
			return
		}

		var failed []pool.TelemetryData
		for _, d := range rows {
			payload, err := json.Marshal(d)
			if err != nil {
				continue
			}
			topic := p.cfg.Topic + "/" + d.CNCID
			token := p.client.Publish(topic, p.cfg.QoS, false, payload)
			if token.WaitTimeout(5 * time.Second) {
				if token.Error() != nil {
					failed = append(failed, d)
				}
			} else {
				failed = append(failed, d)
			}
		}
		if len(failed) > 0 {
			p.store.InsertBatch(failed)
		}
		time.Sleep(100 * time.Millisecond)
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
