package client

import (
	"context"
	"log"
	"sync"
	"sync/atomic"

	"file-transfer/internal/protocol"
)

// Constants for Adaptive Chunking
const (
	MinChunkSize     = 256 * 1024       // 256KB
	MaxChunkSize     = 16 * 1024 * 1024 // 16MB
	DefaultChunkSize = 1 * 1024 * 1024  // 1MB
	WindowSize       = 16               // Number of concurrent jobs (buffer size)
)

// Job represents a single chunk upload task.
type Job struct {
	Offset int64
	Size   int
	Data   []byte // Optional: can be pre-loaded or read by worker
}

// JobResult is sent back by workers after processing a job.
type JobResult struct {
	Job   Job
	Error error
}

// JobManager orchestrates the upload process.
// It generates jobs from missing ranges, manages the worker pool,
// and adapts the chunk size based on performance.
type JobManager struct {
	fileID        string
	totalSize     int64
	missingRanges []protocol.ChunkRange

	currentChunkSize int64
	successCount     int64 // Consecutive successes to trigger size increase

	jobsCh    chan Job
	resultsCh chan JobResult

	// State for progress tracking
	bytesSent  int64
	totalBytes int64

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewJobManager creates a new manager for a specific file transfer.
func NewJobManager(fileID string, totalSize int64, missing []protocol.ChunkRange) *JobManager {
	ctx, cancel := context.WithCancel(context.Background())

	// Calculate total bytes to send based on missing ranges
	var toSend int64
	for _, r := range missing {
		toSend += (r.EndOffset - r.StartOffset)
	}

	return &JobManager{
		fileID:           fileID,
		totalSize:        totalSize,
		missingRanges:    missing,
		currentChunkSize: DefaultChunkSize,
		jobsCh:           make(chan Job, WindowSize),
		resultsCh:        make(chan JobResult, WindowSize),
		totalBytes:       toSend,
		ctx:              ctx,
		cancel:           cancel,
	}
}

// Start begins the job generation and result processing loop.
// It returns a channel that closes when the transfer is complete or fails.
func (jm *JobManager) Start() <-chan error {
	doneCh := make(chan error, 1)

	jm.wg.Add(2)

	// 1. Generator Routine: Creates jobs from ranges
	go jm.generateJobs()

	// 2. Processor Routine: Handles results and adaptive sizing
	go jm.processResults(doneCh)

	return doneCh
}

// Jobs returns the channel that workers should consume.
func (jm *JobManager) Jobs() <-chan Job {
	return jm.jobsCh
}

// Results returns the channel where workers should report status.
func (jm *JobManager) Results() chan<- JobResult {
	return jm.resultsCh
}

// generateJobs iterates over missing ranges and pushes jobs to the queue.
func (jm *JobManager) generateJobs() {
	defer jm.wg.Done()
	defer close(jm.jobsCh) // Signal workers to stop when generation is done

	for _, r := range jm.missingRanges {
		currentOffset := r.StartOffset
		endOffset := r.EndOffset

		for currentOffset < endOffset {
			// Check for cancellation
			select {
			case <-jm.ctx.Done():
				return
			default:
			}

			// Determine size for this chunk
			// We read the atomic chunk size (updated by processor)
			size := atomic.LoadInt64(&jm.currentChunkSize)

			// Don't overshoot the end of the range
			if currentOffset+size > endOffset {
				size = endOffset - currentOffset
			}

			job := Job{
				Offset: currentOffset,
				Size:   int(size),
			}

			// Send job to workers (blocks if window is full)
			select {
			case jm.jobsCh <- job:
				currentOffset += size
			case <-jm.ctx.Done():
				return
			}
		}
	}
}

// processResults listens for worker feedback and adjusts parameters.
func (jm *JobManager) processResults(doneCh chan<- error) {
	defer jm.wg.Done()

	var finishedBytes int64 = 0

	// We need to track active jobs to know when we are truly done
	// Since we don't know exactly how many jobs generateJobs will produce
	// (because chunk size changes), we rely on byte counting.

	for {
		select {
		case result := <-jm.resultsCh:
			if result.Error != nil {
				log.Printf("Chunk failed at offset %d: %v", result.Job.Offset, result.Error)
				jm.handleFailure(result.Job)
			} else {
				finishedBytes += int64(result.Job.Size)
				jm.handleSuccess()

				// Progress Log (optional, could be verbose)
				// log.Printf("Progress: %d / %d bytes", finishedBytes, jm.totalBytes)
			}

			// Check completion
			if finishedBytes >= jm.totalBytes {
				log.Printf("Transfer completed successfully.")
				doneCh <- nil
				return
			}

		case <-jm.ctx.Done():
			doneCh <- jm.ctx.Err()
			return
		}
	}
}

// handleSuccess implements the "AIMD" (Additive Increase, Multiplicative Decrease)
// or similar logic for chunk sizing.
func (jm *JobManager) handleSuccess() {
	// Simple logic: If we have X consecutive successes, increase chunk size.
	// This prevents jitter.
	hits := atomic.AddInt64(&jm.successCount, 1)

	if hits > 5 { // Threshold for increase
		current := atomic.LoadInt64(&jm.currentChunkSize)
		if current < MaxChunkSize {
			newSize := current * 2
			if newSize > MaxChunkSize {
				newSize = MaxChunkSize
			}
			atomic.StoreInt64(&jm.currentChunkSize, newSize)
			atomic.StoreInt64(&jm.successCount, 0)
			log.Printf("Increasing chunk size to %d bytes", newSize)
		}
	}
}

// handleFailure reduces chunk size and re-queues the job.
func (jm *JobManager) handleFailure(failedJob Job) {
	// 1. Decrease Chunk Size (Multiplicative Decrease)
	current := atomic.LoadInt64(&jm.currentChunkSize)
	newSize := current / 2
	if newSize < MinChunkSize {
		newSize = MinChunkSize
	}
	atomic.StoreInt64(&jm.currentChunkSize, newSize)
	atomic.StoreInt64(&jm.successCount, 0) // Reset success streak
	log.Printf("Decreasing chunk size to %d bytes due to failure", newSize)

	// 2. Re-queue logic
	// Strategy: We push the failed job back into the job channel.
	// NOTE: If the job failed because it was too big, we might want to split it.
	// Let's retry the exact job. Ideally, the worker logic handles temporary network blips.

	go func() {
		select {
		case jm.jobsCh <- failedJob:
			// Re-queued successfully
		case <-jm.ctx.Done():
			// Context cancelled, drop it
		}
	}()
}

// Stop cancels the job manager and all workers.
func (jm *JobManager) Stop() {
	jm.cancel()
	jm.wg.Wait()
}
