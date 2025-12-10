package fileutils

import (
	"fmt"
	"io"
	"os"
)

// ReadFileChunk reads a specific segment of bytes from a file.
// It opens the file, reads the chunk, and closes the file.
// Note: For high-concurrency scenarios, it is better to open the file once
// and use ReadChunkFromHandle to avoid syscall overhead.
func ReadFileChunk(filePath string, offset int64, size int) ([]byte, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open file: %w", err)
	}
	defer f.Close()

	return ReadChunkFromHandle(f, offset, size)
}

// ReadChunkFromHandle reads a specific segment from an open file (or any io.ReaderAt).
// It is safe for concurrent use if the underlying reader is thread-safe (like *os.File).
func ReadChunkFromHandle(r io.ReaderAt, offset int64, size int) ([]byte, error) {
	buffer := make([]byte, size)
	n, err := r.ReadAt(buffer, offset)
	if err != nil && err != io.EOF {
		return nil, fmt.Errorf("failed to read at offset %d: %w", offset, err)
	}

	// If we hit EOF or read less than requested, resize the buffer to actual bytes read
	return buffer[:n], nil
}
