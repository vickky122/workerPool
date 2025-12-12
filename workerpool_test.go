package main

import (
	"sync"
	"testing"
	"time"
)

// Test that submitted tasks are executed
func TestWorkerPoolExecutesTasks(t *testing.T) {
	pool := NewWorkerPool(3)

	var mu sync.Mutex
	executed := 0
	taskCount := 5

	for i := 0; i < taskCount; i++ {
		pool.Submit(func() {
			mu.Lock()
			executed++
			mu.Unlock()
		})
	}

	pool.Close()
	pool.Wait()

	if executed != taskCount {
		t.Fatalf("expected %d tasks executed, got %d", taskCount, executed)
	}
}

// Test Wait() blocks until all tasks are done
func TestWorkerPoolWait(t *testing.T) {
	pool := NewWorkerPool(2)

	done := false

	pool.Submit(func() {
		time.Sleep(200 * time.Millisecond)
		done = true
	})

	pool.Close()
	pool.Wait()

	if !done {
		t.Fatalf("Wait() returned before task completed")
	}
}

// Test Close() stops accepting new tasks
func TestWorkerPoolClose(t *testing.T) {
	pool := NewWorkerPool(2)
	pool.Close()

	defer func() {
		if r := recover(); r == nil {
			t.Fatalf("expected panic when submitting to closed channel")
		}
	}()

	pool.Submit(func() {}) // should panic since channel is closed
}

// Test multiple workers execute concurrently
func TestWorkerPoolConcurrency(t *testing.T) {
	pool := NewWorkerPool(3)

	var mu sync.Mutex
	activeWorkers := 0
	maxActive := 0

	var wg sync.WaitGroup
	wg.Add(6)

	for i := 0; i < 6; i++ {
		pool.Submit(func() {
			mu.Lock()
			activeWorkers++
			if activeWorkers > maxActive {
				maxActive = activeWorkers
			}
			mu.Unlock()

			time.Sleep(100 * time.Millisecond)

			mu.Lock()
			activeWorkers--
			mu.Unlock()

			wg.Done()
		})
	}

	pool.Close()
	pool.Wait()
	wg.Wait()

	if maxActive < 2 { // at least 2 workers should run in parallel
		t.Fatalf("expected concurrency, got maxActive=%d", maxActive)
	}
}
