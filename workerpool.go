package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"
)

type Option func(*WorkerPool)

// Job is reset and pooled, which is, frankly, over-engineered for a simple struct,
// but who am I to stop you from practicing micro-optimizations?
type Job struct {
	ID      int
	Payload int
}

func (j *Job) Reset() {
	j.ID = 0
	j.Payload = 0
}

type Result struct {
	JobID  int
	Output int
	Err    error
}

type WorkerPool struct {
	numWorkers         int
	taskProcessingTime time.Duration
	errorRate          int

	jobs       chan *Job
	results    chan Result
	quit       chan struct{} // FIX: This MUST be buffered to prevent Resize deadlock
	logger     *slog.Logger
	ctx        context.Context
	cancel     context.CancelFunc
	shutdownWg sync.WaitGroup
	jobPool    sync.Pool
	mu         sync.Mutex // Protects numWorkers and resize logic
}

func WithNumWorkers(n int) Option {
	return func(wp *WorkerPool) {
		if n > 0 {
			wp.numWorkers = n
		}
	}
}

func WithTaskProcessingTime(d time.Duration) Option {
	return func(wp *WorkerPool) {
		if d > 0 {
			wp.taskProcessingTime = d
		}
	}
}

func WithErrorRate(n int) Option {
	return func(wp *WorkerPool) {
		if n > 0 {
			// Ensure error rate is within a sensible range for demonstration
			if n > 100 {
				n = 100
			}
			wp.errorRate = n
		}
	}
}

func NewWorkerPool(parentCtx context.Context, opts ...Option) *WorkerPool {
	ctx, cancel := context.WithCancel(parentCtx)

	wp := &WorkerPool{
		numWorkers:         4,
		taskProcessingTime: 50 * time.Millisecond,
		errorRate:          5,
		logger:             slog.New(slog.NewTextHandler(os.Stdout, nil)),
		ctx:                ctx,
		cancel:             cancel,
	}

	for _, opt := range opts {
		opt(wp)
	}

	// Initialize channels after numWorkers is set by options.
	queueSize := wp.numWorkers * 2
	wp.jobs = make(chan *Job, queueSize)
	wp.results = make(chan Result, queueSize)

	// CRITICAL FIX: The quit channel must be buffered. If it's unbuffered,
	// the Resize function will block forever when trying to kill workers
	// that are currently busy or waiting on the jobs channel.
	// We buffer it to a large enough number (e.g., initial numWorkers) to absorb
	// the signals during a scale-down operation.
	wp.quit = make(chan struct{}, wp.numWorkers*10)

	wp.jobPool = sync.Pool{New: func() any {
		return &Job{}
	}}

	return wp
}

func (wp *WorkerPool) worker(id int) {
	defer wp.shutdownWg.Done()
	wp.logger.Info("worker started", "worker_id", id)

	for {
		select {
		case <-wp.ctx.Done():
			wp.logger.Info("worker stopped due to context cancellation", "worker_id", id)
			return
		case <-wp.quit:
			// A signal from Resize to stop immediately.
			wp.logger.Info("worker stopped due to explicit resize/scaling down", "worker_id", id)
			return
		case job, ok := <-wp.jobs:
			if !ok {
				// The jobs channel was closed during Shutdown.
				wp.logger.Info("worker stopped due to jobs channel closing", "worker_id", id)
				return
			}

			wp.logger.Info("job started", "worker_id", id, "job_id", job.ID)
			var output int
			var err error

			// --- Simulate Processing ---
			select {
			case <-wp.ctx.Done():
				err = wp.ctx.Err()
			case <-time.After(wp.taskProcessingTime):
				// Simulate error based on errorRate
				if job.ID%wp.errorRate == 0 {
					err = errors.New("simulated processing error")
				} else {
					output = job.Payload * job.Payload
				}
			}

			// --- Report Result (with context check to prevent deadlock/leak) ---
			result := Result{JobID: job.ID, Output: output, Err: err}
			select {
			case wp.results <- result:
				// Success
			case <-wp.ctx.Done():
				// If the context is cancelled while trying to send the result, log it.
				wp.logger.Warn("could not send result, context cancelled", "job_id", job.ID)
			}

			// Return job to the pool, ensuring Reset is called
			job.Reset()
			wp.jobPool.Put(job)
		}
	}
}

func (wp *WorkerPool) Start() {
	wp.logger.Info("starting worker pool", "num_workers", wp.numWorkers)
	for i := 1; i <= wp.numWorkers; i++ {
		wp.shutdownWg.Add(1)
		go wp.worker(i)
	}
}

func (wp *WorkerPool) Resize(newSize int) {
	wp.mu.Lock()
	defer wp.mu.Unlock()

	if newSize <= 0 || newSize == wp.numWorkers {
		return
	}

	oldNumWorkers := wp.numWorkers

	if newSize > oldNumWorkers {
		diff := newSize - oldNumWorkers
		wp.logger.Info("scaling up worker pool", "adding", diff, "new_total", newSize)
		// Start worker IDs from the next available ID
		for i := 1; i <= diff; i++ {
			wp.shutdownWg.Add(1)
			go wp.worker(oldNumWorkers + i)
		}
	} else {
		diff := oldNumWorkers - newSize
		wp.logger.Info("scaling down worker pool", "removing", diff, "new_total", newSize)
		for i := 0; i < diff; i++ {
			// Because wp.quit is buffered, this send is non-blocking,
			// preventing the Resize function from locking up.
			wp.quit <- struct{}{}
		}
	}
	wp.numWorkers = newSize
}

func (wp *WorkerPool) GenerateJobs(payloads []int) error {
	if len(payloads) == 0 {
		return nil
	}
	for i, p := range payloads {
		// Acquire job from pool
		v := wp.jobPool.Get()
		job, ok := v.(*Job)
		if !ok {
			// This should theoretically never happen if the sync.Pool New func is correct
			wp.logger.Error("sync.Pool returned wrong type", "type", fmt.Sprintf("%T", v))
			return errors.New("internal pool error")
		}
		job.ID = i + 1
		job.Payload = p

		// Send job or check context cancellation
		select {
		case wp.jobs <- job:
		case <-wp.ctx.Done():
			// If context cancels, return the job to the pool before exiting
			job.Reset()
			wp.jobPool.Put(job)
			return wp.ctx.Err()
		}
	}
	return nil
}

func (wp *WorkerPool) Results() <-chan Result {
	return wp.results
}

func (wp *WorkerPool) Shutdown() {
	wp.logger.Info("shutting down worker pool")

	// 1. Cancel the context, signaling all workers to stop
	wp.cancel()

	// 2. Close the jobs channel (must be after context cancellation to handle pending jobs gracefully)
	close(wp.jobs)

	// 3. Wait for all workers to finish (triggered by context cancellation and closed jobs channel)
	wp.shutdownWg.Wait()

	// 4. Close the results channel so the results collector goroutine can exit
	close(wp.results)
	wp.logger.Info("worker pool shut down complete")
}

func main() {
	// A main context for the entire application life cycle
	appCtx, appCancel := context.WithCancel(context.Background())
	defer appCancel()

	// Initial pool setup
	pool := NewWorkerPool(
		appCtx,
		WithNumWorkers(3),
		WithTaskProcessingTime(100*time.Millisecond), // Shorter time for faster demonstration
		WithErrorRate(3), // Every 3rd job fails, just to keep things interesting
	)
	pool.Start()

	var resultsWg sync.WaitGroup
	resultsWg.Add(1)
	go func() {
		defer resultsWg.Done()
		for result := range pool.Results() {
			if result.Err != nil {
				pool.logger.Error("job failed", "job_id", result.JobID, "error", result.Err)
			} else {
				pool.logger.Info("job finished successfully", "job_id", result.JobID, "result", result.Output)
			}
		}
		pool.logger.Info("results collector finished")
	}()

	var payloads []int
	for i := 1; i <= 20; i++ {
		payloads = append(payloads, i)
	}
	pool.GenerateJobs(payloads)

	// Demonstration of Resize (now non-blocking!)
	time.Sleep(500 * time.Millisecond)
	pool.logger.Info("Main: Resizing pool UP to 5 workers")
	pool.Resize(5) // Scale up: adds 2 new workers (4, 5)

	time.Sleep(1000 * time.Millisecond)
	pool.logger.Info("Main: Resizing pool DOWN to 2 workers")
	pool.Resize(2) // Scale down: sends 3 quit signals

	time.Sleep(500 * time.Millisecond)
	// Add a few more jobs to ensure the remaining 2 workers are active
	pool.GenerateJobs([]int{21, 22, 23, 24, 25})

	time.Sleep(1500 * time.Millisecond)
	pool.Shutdown()

	resultsWg.Wait()
	fmt.Println("\nProgram finished gracefully.")
}
