package pool

import (
	"context"
	"sync"
	"time"
)

type Task func()

type Pool struct {
	tasks    chan Task
	wg       sync.WaitGroup
	mu       sync.RWMutex
	workers  int
	running  bool
	ctx      context.Context
	cancel   context.CancelFunc
}

func NewPool(size int) *Pool {
	if size <= 0 {
		size = 100
	}
	return &Pool{
		tasks:   make(chan Task, size*2),
		workers: size,
	}
}

func (p *Pool) Start() {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.running {
		return
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	p.running = true

	for i := 0; i < p.workers; i++ {
		p.wg.Add(1)
		go p.worker(i)
	}
}

func (p *Pool) worker(id int) {
	defer p.wg.Done()
	for {
		select {
		case <-p.ctx.Done():
			return
		case task, ok := <-p.tasks:
			if !ok {
				return
			}
			p.safeRun(task)
		}
	}
}

func (p *Pool) safeRun(task Task) {
	defer func() {
		_ = recover()
	}()
	task()
}

func (p *Pool) Submit(task Task) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if !p.running {
		return false
	}
	select {
	case p.tasks <- task:
		return true
	default:
		return false
	}
}

func (p *Pool) SubmitWithTimeout(task Task, timeout time.Duration) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if !p.running {
		return false
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case p.tasks <- task:
		return true
	case <-timer.C:
		return false
	}
}

func (p *Pool) Stop() {
	p.mu.Lock()
	if !p.running {
		p.mu.Unlock()
		return
	}
	p.running = false
	p.cancel()
	close(p.tasks)
	p.mu.Unlock()
	p.wg.Wait()
}

func (p *Pool) Running() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.running
}

func (p *Pool) WorkerCount() int {
	return p.workers
}
