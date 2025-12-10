package client

import (
	"context"
	"log"
	"os"
	"sync"

	"file-transfer/internal/fileutils"
	"file-transfer/internal/protocol"
)

// StartWorker spins up a new worker goroutine.
func StartWorker(
	ctx context.Context,
	wg *sync.WaitGroup,
	client protocol.FileTransferServiceClient,
	filePath string,
	meta *protocol.FileMetadata,
	jobs <-chan Job,
	results chan<- JobResult,
) {
	defer wg.Done()

	file, err := os.Open(filePath)
	if err != nil {
		log.Printf("Worker failed to open file: %v", err)
		return
	}
	defer file.Close()

	var stream protocol.FileTransferService_UploadFileClient

	// Helper to cleanly close and wait for server response
	closeStream := func() {
		if stream == nil {
			return
		}
		// We use CloseAndRecv to ensure the server processed everything
		resp, err := stream.CloseAndRecv()
		if err != nil {
			log.Printf("Worker stream close error: %v", err)
		} else if resp != nil && resp.Status != protocol.UploadStatus_SUCCESS && resp.Status != protocol.UploadStatus_IN_PROGRESS {
			log.Printf("Worker stream closed but server returned status: %v", resp.Status)
		}
		stream = nil
	}

	// Helper to establish a new stream
	resetStream := func() error {
		// Close existing stream if any (without waiting, as we are resetting due to error or start)
		if stream != nil {
			_ = stream.CloseSend()
		}

		var err error
		// Create stream with the worker context (no additional timeout here, rely on keepalive)
		stream, err = client.UploadFile(ctx)
		if err != nil {
			return err
		}

		req := &protocol.FileUploadRequest{
			Payload: &protocol.FileUploadRequest_Metadata{
				Metadata: meta,
			},
		}

		if err := stream.Send(req); err != nil {
			return err
		}
		return nil
	}

	// Ensure we close the stream when the worker exits
	defer closeStream()

	for job := range jobs {
		select {
		case <-ctx.Done():
			return
		default:
		}

		if stream == nil {
			if err := resetStream(); err != nil {
				results <- JobResult{Job: job, Error: err}
				continue
			}
		}

		data, err := fileutils.ReadChunkFromHandle(file, job.Offset, job.Size)
		if err != nil {
			results <- JobResult{Job: job, Error: err}
			continue
		}

		req := &protocol.FileUploadRequest{
			Payload: &protocol.FileUploadRequest_Chunk{
				Chunk: &protocol.Chunk{
					Offset: job.Offset,
					Data:   data,
				},
			},
		}

		// Log before sending large chunks to detect blocking
		if len(data) > 8*1024*1024 { // Log for chunks > 8MB
			log.Printf("Worker sending large chunk: offset=%d size=%d bytes", job.Offset, len(data))
		}

		if err := stream.Send(req); err != nil {
			log.Printf("Worker stream.Send failed for chunk at offset %d: %v", job.Offset, err)
			stream = nil
			results <- JobResult{Job: job, Error: err}
		} else {
			if len(data) > 8*1024*1024 {
				log.Printf("Worker successfully sent large chunk at offset %d", job.Offset)
			}
			results <- JobResult{Job: job, Error: nil}
		}
	}

	// Loop finished naturally (jobs channel closed).
	// The defer closeStream() will trigger now, waiting for server ack.
}
