package grpc

import (
	"context"
	"io"
	"log"

	"file-transfer/internal/protocol"
	"file-transfer/internal/server"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// FileTransferServer implements the gRPC FileTransferService.
type FileTransferServer struct {
	protocol.UnimplementedFileTransferServiceServer
	uploadDir string
}

// NewServer creates a new FileTransferServer instance.
func NewServer(uploadDir string) *FileTransferServer {
	return &FileTransferServer{
		uploadDir: uploadDir,
	}
}

// GetUploadStatus checks the state of a file transfer to allow resumption.
func (s *FileTransferServer) GetUploadStatus(ctx context.Context, req *protocol.UploadStatusRequest) (*protocol.UploadStatusResponse, error) {
	fileID := req.GetFileId()
	if fileID == "" {
		return nil, status.Error(codes.InvalidArgument, "file_id is required")
	}

	store, err := server.GetOrCreateStore(fileID, 0, s.uploadDir)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to access transfer store: %v", err)
	}
	defer store.Release()

	ranges := store.GetMissingRanges()

	pbRanges := make([]*protocol.ChunkRange, len(ranges))
	for i, r := range ranges {
		pbRanges[i] = &protocol.ChunkRange{
			StartOffset: r.Start,
			EndOffset:   r.End,
		}
	}

	return &protocol.UploadStatusResponse{
		FileId:             fileID,
		TotalBytesReceived: 0, // Simplified
		MissingChunks:      pbRanges,
	}, nil
}

// UploadFile handles the client-streaming upload.
func (s *FileTransferServer) UploadFile(stream protocol.FileTransferService_UploadFileServer) error {
	var store *server.TransferStore
	var fileID string
	var totalSize int64
	var fileName string

	// 1. Receive the first message (Must be Metadata)
	req, err := stream.Recv()
	if err != nil {
		log.Printf("Error receiving metadata: %v", err)
		return status.Errorf(codes.Unknown, "failed to receive metadata: %v", err)
	}

	meta := req.GetMetadata()
	if meta == nil {
		log.Printf("Error: First message was not metadata")
		return status.Error(codes.InvalidArgument, "first message must be file metadata")
	}

	fileID = meta.FileId
	totalSize = meta.TotalSize
	fileName = meta.FileName

	log.Printf("Start upload stream for FileID: %s...", fileID)

	// 2. Initialize TransferStore
	store, err = server.GetOrCreateStore(fileID, totalSize, s.uploadDir)
	if err != nil {
		log.Printf("Error creating store: %v", err)
		return status.Errorf(codes.Internal, "failed to initialize store: %v", err)
	}
	defer store.Release()

	// 3. Loop to receive chunks
	chunksReceived := 0
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			// Stream finished
			break
		}
		if err != nil {
			log.Printf("Stream error during chunks: %v", err)
			return status.Errorf(codes.Unknown, "stream error: %v", err)
		}

		chunk := req.GetChunk()
		if chunk == nil {
			log.Printf("Warning: Received non-chunk message after metadata")
			continue
		}

		// Write the chunk
		if err := store.WriteChunk(chunk.Offset, chunk.Data); err != nil {
			log.Printf("WriteChunk error: %v", err)
			return status.Errorf(codes.Internal, "write failed: %v", err)
		}
		chunksReceived++
	}

	log.Printf("Stream finished. Chunks received: %d. Checking completeness...", chunksReceived)

	// 4. Finalize
	// Check if transfer is complete
	if !store.IsComplete() {
		log.Printf("File %s incomplete. Keeping .part file.", fileID)
		return stream.SendAndClose(&protocol.FileUploadResponse{
			FileId: fileID,
			Status: protocol.UploadStatus_IN_PROGRESS,
		})
	}

	if err := store.CompleteTransfer(fileName); err != nil {
		log.Printf("CompleteTransfer error: %v", err)
		return status.Errorf(codes.Internal, "failed to finalize file: %v", err)
	}

	log.Printf("Upload SUCCESS for FileID: %s. Saved as %s", fileID, fileName)

	return stream.SendAndClose(&protocol.FileUploadResponse{
		FileId: fileID,
		Status: protocol.UploadStatus_SUCCESS,
	})
}
