package logflow

import (
	"errors"
	"fmt"
	"sync"
)

var (
	ErrTaskNotFound = errors.New("task not found")
	ErrInvalidState = errors.New("invalid task state")
)

type Service struct {
	mu         sync.RWMutex
	pool       *WorkerPool
	activeSync int
	tasks      map[int]Task
	nextID     int
	processor  Processor
}

func NewService(processor Processor) *Service {
	return &Service{
		tasks:     make(map[int]Task),
		nextID:    1,
		processor: processor,
	}
}

func (s *Service) CreateTask(logs []string) (Task, error) {
	if err := s.processor.Validate(logs); err != nil {
		return Task{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	task := Task{
		ID:     s.nextID,
		Logs:   append([]string(nil), logs...),
		Status: StatusPending,
	}

	s.tasks[task.ID] = task
	s.nextID++

	return cloneTask(task), nil
}

func (s *Service) GetTask(id int) (Task, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	task, exists := s.tasks[id]
	if !exists {
		return Task{}, fmt.Errorf(
			"%w: id=%d",
			ErrTaskNotFound,
			id,
		)
	}

	return cloneTask(task), nil
}

func cloneTask(task Task) Task {
	task.Logs = append([]string(nil), task.Logs...)

	if task.Result != nil {
		result := *task.Result
		task.Result = &result
	}

	return task
}

// ProcessTask preserves the SIS 1 synchronous API. Once a pool is started,
// all processing must go through Submit to respect the worker limit.
func (s *Service) ProcessTask(id int) (Task, error) {
	s.mu.Lock()
	if s.pool != nil {
		s.mu.Unlock()
		return Task{}, ErrUseQueue
	}
	s.activeSync++
	defer func() { s.mu.Lock(); s.activeSync--; s.mu.Unlock() }()
	return s.processLocked(id, StatusPending)
}

func (s *Service) processQueued(id int) {
	s.mu.Lock()
	_, _ = s.processLocked(id, StatusQueued)
}

// processLocked takes ownership of the held write lock and releases it.
func (s *Service) processLocked(id int, expected TaskStatus) (Task, error) {
	task, ok := s.tasks[id]
	if !ok {
		s.mu.Unlock()
		return Task{}, fmt.Errorf("%w: id=%d", ErrTaskNotFound, id)
	}
	if task.Status != expected {
		s.mu.Unlock()
		return Task{}, fmt.Errorf("%w: task %d has status %s", ErrInvalidState, id, task.Status)
	}
	task.Status = StatusProcessing
	s.tasks[id] = task
	s.mu.Unlock()
	result, err := s.processor.Process(append([]string(nil), task.Logs...))
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		task.Status = StatusFailed
		task.Error = err.Error()
		if expected == StatusPending {
			task.Status = StatusPending
			task.Error = ""
		}
		s.tasks[id] = task
		return Task{}, fmt.Errorf("process task %d: %w", id, err)
	}
	task.Result = &result
	task.Status = StatusCompleted
	s.tasks[id] = task
	return cloneTask(task), nil
}
