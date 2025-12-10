package client

import (
	"context"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	"file-transfer/internal/fileutils"
	"file-transfer/internal/protocol"
)

const NumWorkers = 8

// Upload orchestrates the file transfer process for a single file.
// localPath: The path to the file on the local disk.
// remotePath: The relative path/filename to save on the server. If empty, uses filepath.Base(localPath).
// serverAddr: The address of the receiver.
func Upload(ctx context.Context, localPath string, remotePath string, serverAddr string) error {
	// 1. Prepare File Info
	log.Printf("Preparing upload for: %s", localPath)

	fileInfo, err := os.Stat(localPath)
	if err != nil {
		return fmt.Errorf("failed to stat file: %w", err)
	}

	// Calculate hash to use as robust File ID (enables stateless resumption)
	// log.Println("Calculating file hash...") // Reduced verbosity for folder transfers
	hash, err := fileutils.CalculateSHA256(localPath)
	if err != nil {
		return fmt.Errorf("failed to calculate hash: %w", err)
	}
	// log.Printf("File Hash: %s", hash)

	fileID := hash // Using hash as ID for resumption based on content

	// Determine the name to send to the server
	fileName := remotePath
	if fileName == "" {
		fileName = filepath.Base(localPath)
	}
	// Normalize to forward slashes for protocol consistency
	fileName = filepath.ToSlash(fileName)

	totalSize := fileInfo.Size()

	// 2. Connect to Server
	// Set max message sizes to support large chunks (up to 32MB)
	maxMsgSize := 32 * 1024 * 1024 // 32 MB

	// Configure keepalive to prevent connection drops during large transfers
	kacp := keepalive.ClientParameters{
		Time:                10 * time.Second, // Send pings every 10 seconds
		Timeout:             3 * time.Second,  // Wait 3 seconds for ping ack
		PermitWithoutStream: true,             // Allow pings even when no active RPCs
	}

	conn, err := grpc.Dial(
		serverAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(maxMsgSize),
			grpc.MaxCallSendMsgSize(maxMsgSize),
		),
		grpc.WithKeepaliveParams(kacp),
		grpc.WithInitialWindowSize(int32(maxMsgSize)),       // Initial flow control window
		grpc.WithInitialConnWindowSize(int32(maxMsgSize*2)), // Connection-level flow control
	)
	if err != nil {
		return fmt.Errorf("failed to connect to server: %w", err)
	}
	defer conn.Close()

	client := protocol.NewFileTransferServiceClient(conn)

	// 3. Check Upload Status (Resumption)
	// log.Println("Checking upload status on server...")
	statusReq := &protocol.UploadStatusRequest{FileId: fileID}
	statusResp, err := client.GetUploadStatus(ctx, statusReq)
	if err != nil {
		return fmt.Errorf("failed to get upload status: %w", err)
	}

	pbMissing := statusResp.GetMissingChunks()

	// Handle case where server returns empty list (could mean new or done)
	if len(pbMissing) == 0 {
		// If bytes received == total, we are done.
		if statusResp.TotalBytesReceived == totalSize && totalSize > 0 {
			log.Printf("Skipping '%s': Already fully uploaded.", fileName)
			return nil
		}
		// Otherwise, assume it's a new file and we need to send everything
		pbMissing = []*protocol.ChunkRange{
			{StartOffset: 0, EndOffset: totalSize},
		}
	}

	// Convert Protobuf pointers to values for JobManager
	missing := make([]protocol.ChunkRange, len(pbMissing))
	for i, r := range pbMissing {
		missing[i] = *r
	}

	// log.Printf("Resuming upload for %s. Missing ranges: %d segments.", fileName, len(missing))

	// 4. Initialize Job Manager
	jm := NewJobManager(fileID, totalSize, missing)

	// 5. Start Workers
	var wg sync.WaitGroup
	meta := &protocol.FileMetadata{
		FileId:         fileID,
		FileName:       fileName,
		TotalSize:      totalSize,
		FileHashSha256: hash,
	}

	// log.Printf("Starting %d workers...", NumWorkers)
	wg.Add(NumWorkers)
	for i := 0; i < NumWorkers; i++ {
		go StartWorker(ctx, &wg, client, localPath, meta, jm.Jobs(), jm.Results())
	}

	// 6. Start Job Generation and Wait
	startTime := time.Now()

	// Start the manager (returns a channel that closes on error or success)
	doneCh := jm.Start()

	// Wait for manager to finish
	err = <-doneCh

	if err != nil {
		jm.Stop()
	}

	wg.Wait()
	jm.Stop() // Cleanup context/resources

	if err != nil {
		return fmt.Errorf("upload failed for %s: %w", fileName, err)
	}

	duration := time.Since(startTime)
	log.Printf("Uploaded '%s' successfully in %v.", fileName, duration)
	return nil
}

// UploadFolder recursively uploads a directory to the server.
// It preserves the folder structure relative to the root folder.
func UploadFolder(ctx context.Context, localFolderPath string, serverAddr string) error {
	log.Printf("Starting recursive upload for folder: %s", localFolderPath)

	// Get the name of the root folder so we can include it in the remote path
	// e.g. Uploading "photos" -> server receives "photos/img1.jpg"
	rootDirName := filepath.Base(localFolderPath)

	return filepath.WalkDir(localFolderPath, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return fmt.Errorf("walk error at %s: %w", path, err)
		}

		// Skip directories (we only upload files, server creates dirs as needed)
		if d.IsDir() {
			return nil
		}

		// Check context before proceeding with next file
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		// Calculate relative path
		// If localFolderPath is "/a/b/photos" and path is "/a/b/photos/vacation/img.jpg"
		// relPath is "vacation/img.jpg"
		relPath, err := filepath.Rel(localFolderPath, path)
		if err != nil {
			return fmt.Errorf("failed to get relative path: %w", err)
		}

		// Construct the final remote path: "photos/vacation/img.jpg"
		remotePath := filepath.Join(rootDirName, relPath)

		// Perform the upload
		if err := Upload(ctx, path, remotePath, serverAddr); err != nil {
			log.Printf("Failed to upload file %s: %v", path, err)
			// Option: return err to stop entire transfer, or continue?
			// For now, we stop on error to ensure consistency.
			return err
		}

		return nil
	})
}
