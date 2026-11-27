package logflow

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type gatedProcessor struct {
	LogProcessor
	entered chan struct{}
	release chan struct{}
	calls   atomic.Int32
}

func (p *gatedProcessor) Process(logs []string) (LogResult, error) {
	p.calls.Add(1)
	p.entered <- struct{}{}
	<-p.release
	return p.LogProcessor.Process(logs)
}
func await(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for worker")
	}
}
func create(t *testing.T, s *Service, logs []string) Task {
	t.Helper()
	task, err := s.CreateTask(logs)
	if err != nil {
		t.Fatal(err)
	}
	return task
}
func submit(t *testing.T, s *Service, id int) {
	t.Helper()
	if err := s.Submit(id); err != nil {
		t.Fatal(err)
	}
}
func checkStatus(t *testing.T, s *Service, id int, want TaskStatus) Task {
	t.Helper()
	task, err := s.GetTask(id)
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != want {
		t.Fatalf("task %d: got %s, want %s", id, task.Status, want)
	}
	return task
}
func TestWorkerPoolOverlapAndQueueFull(t *testing.T) {
	p := &gatedProcessor{entered: make(chan struct{}, 4), release: make(chan struct{})}
	s := NewService(p)
	if err := s.Start(2, 1); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	release := func() { once.Do(func() { close(p.release) }) }
	t.Cleanup(func() { release(); s.Shutdown() })
	a := create(t, s, validLogs())
	b := create(t, s, []string{"2026-10-16 11:00:00 INFO OK"})
	c := create(t, s, validLogs())
	d := create(t, s, validLogs())
	submit(t, s, a.ID)
	await(t, p.entered)
	submit(t, s, b.ID)
	await(t, p.entered)
	// Both workers entered Process before either was released.
	checkStatus(t, s, a.ID, StatusProcessing)
	checkStatus(t, s, b.ID, StatusProcessing)
	submit(t, s, c.ID)
	checkStatus(t, s, c.ID, StatusQueued)
	if err := s.Submit(c.ID); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("queued duplicate: %v", err)
	}
	if err := s.Submit(a.ID); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("processing duplicate: %v", err)
	}
	if err := s.Submit(d.ID); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("full queue: %v", err)
	}
	checkStatus(t, s, d.ID, StatusPending)
	if p.calls.Load() != 2 {
		t.Fatal("worker limit exceeded")
	}
	release()
	s.Shutdown()
	s.Shutdown()
	for _, id := range []int{a.ID, c.ID} {
		task := checkStatus(t, s, id, StatusCompleted)
		if task.Result == nil || *task.Result != (LogResult{Total: 4, InfoCount: 1, WarnCount: 1, ErrorCount: 2, ErrorRate: 50}) {
			t.Fatalf("wrong result: %+v", task.Result)
		}
	}
	task := checkStatus(t, s, b.ID, StatusCompleted)
	if task.Result == nil || *task.Result != (LogResult{Total: 1, InfoCount: 1}) {
		t.Fatalf("wrong result: %+v", task.Result)
	}
	if p.calls.Load() != 3 {
		t.Fatal("accepted tasks not processed exactly once")
	}
	if err := s.Submit(d.ID); !errors.Is(err, ErrPoolStopped) {
		t.Fatalf("after shutdown: %v", err)
	}
}
func TestPoolInvalidOperations(t *testing.T) {
	s := NewService(LogProcessor{})
	task := create(t, s, validLogs())
	if err := s.Submit(task.ID); !errors.Is(err, ErrPoolNotStarted) {
		t.Fatal(err)
	}
	if err := s.Start(1, 1); !errors.Is(err, ErrInvalidPoolConfig) {
		t.Fatal(err)
	}
	if err := s.Start(2, 0); !errors.Is(err, ErrInvalidPoolConfig) {
		t.Fatal(err)
	}
	if err := s.Start(2, 2); err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown()
	if err := s.Start(2, 2); !errors.Is(err, ErrPoolStarted) {
		t.Fatal(err)
	}
	if err := s.Submit(999); !errors.Is(err, ErrTaskNotFound) {
		t.Fatal(err)
	}
	if _, err := s.ProcessTask(task.ID); !errors.Is(err, ErrUseQueue) {
		t.Fatal(err)
	}
	submit(t, s, task.ID)
	// Either queued, processing or completed; all must reject duplicates.
	if err := s.Submit(task.ID); !errors.Is(err, ErrInvalidState) {
		t.Fatal(err)
	}
}

type failingProcessor struct{ LogProcessor }

func (failingProcessor) Process([]string) (LogResult, error) {
	return LogResult{}, errors.New("processing failed")
}
func TestWorkerFailure(t *testing.T) {
	s := NewService(failingProcessor{})
	if err := s.Start(2, 1); err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown()
	task := create(t, s, validLogs())
	submit(t, s, task.ID)
	s.Shutdown()
	got := checkStatus(t, s, task.ID, StatusFailed)
	if got.Result != nil || got.Error != "processing failed" {
		t.Fatalf("wrong failure: %+v", got)
	}
}
func TestConcurrentAccessAndShutdown(t *testing.T) {
	const n = 64
	s := NewService(LogProcessor{})
	if err := s.Start(3, n); err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown()
	var wg sync.WaitGroup
	type outcome struct {
		id  int
		err error
	}
	results := make(chan outcome, n)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			task, err := s.CreateTask(validLogs())
			if err != nil {
				results <- outcome{0, err}
				return
			}
			err = s.Submit(task.ID)
			if _, readErr := s.GetTask(task.ID); readErr != nil {
				t.Error(readErr)
			}
			results <- outcome{task.ID, err}
		}()
	}
	// Race shutdown against submissions and concurrent reads/creates.
	wg.Add(2)
	for i := 0; i < 2; i++ {
		go func() { defer wg.Done(); <-start; s.Shutdown() }()
	}
	close(start)
	wg.Wait()
	close(results)
	seen := map[int]bool{}
	for r := range results {
		if r.id == 0 || seen[r.id] {
			t.Fatalf("invalid or duplicate ID: %d, %v", r.id, r.err)
		}
		seen[r.id] = true
		if r.err == nil {
			task := checkStatus(t, s, r.id, StatusCompleted)
			if task.Result == nil || task.Result.Total != 4 {
				t.Fatal("lost result")
			}
		} else if errors.Is(r.err, ErrPoolStopped) {
			checkStatus(t, s, r.id, StatusPending)
		} else {
			t.Fatal(r.err)
		}
	}
	if len(seen) != n {
		t.Fatal("missing tasks")
	}
}
func TestConcurrentDuplicateSubmission(t *testing.T) {
	s := NewService(LogProcessor{})
	if err := s.Start(2, 2); err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown()
	task := create(t, s, validLogs())
	var wg sync.WaitGroup
	var accepted atomic.Int32
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := s.Submit(task.ID)
			if err == nil {
				accepted.Add(1)
			} else if !errors.Is(err, ErrInvalidState) {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	s.Shutdown()
	if accepted.Load() != 1 {
		t.Fatalf("accepted %d times", accepted.Load())
	}
	checkStatus(t, s, task.ID, StatusCompleted)
}
