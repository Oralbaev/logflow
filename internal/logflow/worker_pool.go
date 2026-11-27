package logflow

import (
	"errors"
	"fmt"
	"sync"
)

var (
	ErrQueueFull         = errors.New("task queue is full")
	ErrPoolStopped       = errors.New("worker pool stopped")
	ErrPoolNotStarted    = errors.New("worker pool not started")
	ErrPoolStarted       = errors.New("worker pool already started")
	ErrInvalidPoolConfig = errors.New("need at least two workers and positive queue capacity")
	ErrUseQueue          = errors.New("use Submit when worker pool is enabled")
	ErrSyncActive        = errors.New("synchronous processing is active")
)

type WorkerPool struct {
	queue   chan int
	wg      sync.WaitGroup
	stopped bool // protected by Service.mu, like queue submission and closure
}

// Start starts a fixed pool once. Processor implementations must support
// concurrent Validate and Process calls.
func (s *Service) Start(workers, capacity int) error {
	if workers < 2 || capacity < 1 {
		return ErrInvalidPoolConfig
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pool != nil {
		return ErrPoolStarted
	}
	if s.activeSync != 0 {
		return ErrSyncActive
	}
	p := &WorkerPool{queue: make(chan int, capacity)}
	s.pool = p
	p.wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer p.wg.Done()
			for id := range p.queue {
				s.processQueued(id)
			}
		}()
	}
	return nil
}

// Submit returns as soon as a task is accepted or rejected.
func (s *Service) Submit(id int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.pool
	if p == nil {
		return ErrPoolNotStarted
	}
	if p.stopped {
		return ErrPoolStopped
	}
	task, ok := s.tasks[id]
	if !ok {
		return fmt.Errorf("%w: id=%d", ErrTaskNotFound, id)
	}
	if task.Status != StatusPending {
		return fmt.Errorf("%w: task %d has status %s", ErrInvalidState, id, task.Status)
	}
	select {
	case p.queue <- id:
		task.Status = StatusQueued
		s.tasks[id] = task
		return nil
	default:
		return ErrQueueFull
	}
}

// Shutdown stops submissions, drains accepted tasks and joins all workers.
// Multiple simultaneous calls are safe.
func (s *Service) Shutdown() {
	s.mu.Lock()
	p := s.pool
	if p == nil {
		s.mu.Unlock()
		return
	}
	if !p.stopped {
		p.stopped = true
		close(p.queue)
	}
	s.mu.Unlock()
	p.wg.Wait()
}
