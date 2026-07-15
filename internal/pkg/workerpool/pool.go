package workerpool

import (
	"context"
	"sync"
)

type Pool struct {
	size    int
	sem     chan struct{}
	wg      sync.WaitGroup
	once    sync.Once
	closed  bool
	closeMu sync.Mutex
}

func New(size int) *Pool {
	if size < 1 {
		size = 1
	}
	return &Pool{
		size: size,
		sem:  make(chan struct{}, size),
	}
}

func (p *Pool) Submit(ctx context.Context, fn func(context.Context) error) error {
	p.closeMu.Lock()
	if p.closed {
		p.closeMu.Unlock()
		return context.Canceled
	}
	p.closeMu.Unlock()

	select {
	case p.sem <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}

	p.wg.Add(1)
	go func() {
		defer func() {
			<-p.sem
			p.wg.Done()
		}()
		_ = fn(ctx)
	}()

	return nil
}

func (p *Pool) Close() {
	p.once.Do(func() {
		p.closeMu.Lock()
		p.closed = true
		p.closeMu.Unlock()
		p.wg.Wait()
	})
}
