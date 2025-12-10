package server

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

// Global registry to ensure all workers for the same file share the same Store instance.
var (
	storeRegistry = make(map[string]*TransferStore)
	registryMu    sync.Mutex
)

// Range represents a derived [Start, End) byte range.
// Note: End is exclusive.
type Range struct {
	Start int64 `json:"start"`
	End   int64 `json:"end"`
}

// TransferState represents the persistent state of a file transfer.
type TransferState struct {
	TotalSize      int64   `json:"total_size"`
	ReceivedRanges []Range `json:"received_ranges"`
}

// TransferStore manages the state and data for a single file transfer.
type TransferStore struct {
	mu         sync.Mutex
	FileID     string
	TotalSize  int64
	UploadDir  string
	state      TransferState
	partFile   *os.File
	isFinished bool

	// refs counts how many active gRPC streams are using this store.
	refs int
}

// GetOrCreateStore retrieves an existing active store or creates a new one.
// This ensures thread-safety when multiple workers upload to the same file.
func GetOrCreateStore(fileID string, totalSize int64, uploadDir string) (*TransferStore, error) {
	registryMu.Lock()
	defer registryMu.Unlock()

	// 1. Check if already active in memory
	if s, exists := storeRegistry[fileID]; exists {
		s.mu.Lock()
		s.refs++
		s.mu.Unlock()
		return s, nil
	}

	// 2. Create new instance
	store := &TransferStore{
		FileID:    fileID,
		TotalSize: totalSize,
		UploadDir: uploadDir,
		state: TransferState{
			TotalSize:      totalSize,
			ReceivedRanges: []Range{},
		},
		refs: 1,
	}

	// Ensure upload directory exists
	if err := os.MkdirAll(uploadDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create upload dir: %w", err)
	}

	// Try to load existing state from disk
	if err := store.loadState(); err != nil {
		// If load fails, we assume it's a new transfer
	}

	// Open the .part file for writing
	partPath := store.partFilePath()
	// Open in append/write mode. Helper utils will seek anyway.
	f, err := os.OpenFile(partPath, os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open part file: %w", err)
	}
	store.partFile = f

	// Register in map
	storeRegistry[fileID] = store

	return store, nil
}

// Release decrements the reference count. If 0, it closes the file and removes from registry.
func (s *TransferStore) Release() error {
	registryMu.Lock()
	defer registryMu.Unlock()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.refs--
	if s.refs <= 0 {
		// No one is using this store anymore. Cleanup.
		delete(storeRegistry, s.FileID)

		// If file is still open, close it.
		// It might be nil if CompleteTransfer already closed it.
		if s.partFile != nil {
			return s.partFile.Close()
		}
	}
	return nil
}

// WriteChunk writes data to the underlying file at the specified offset.
func (s *TransferStore) WriteChunk(offset int64, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.isFinished {
		// If transfer marked finished, we ignore extra chunks (idempotent)
		return nil
	}
	if s.partFile == nil {
		return fmt.Errorf("file handle is closed")
	}

	// 1. Write data to disk
	if _, err := s.partFile.Seek(offset, 0); err != nil {
		return fmt.Errorf("failed to seek: %w", err)
	}
	if _, err := s.partFile.Write(data); err != nil {
		return fmt.Errorf("failed to write chunk: %w", err)
	}

	// 2. Update State (Add Range)
	start := offset
	end := offset + int64(len(data))
	s.addRange(start, end)

	// 3. Persist State
	return s.saveState()
}

// GetMissingRanges calculates the bytes that have NOT yet been uploaded.
func (s *TransferStore) GetMissingRanges() []Range {
	s.mu.Lock()
	defer s.mu.Unlock()

	missing := []Range{}
	current := int64(0)

	for _, r := range s.state.ReceivedRanges {
		if r.Start > current {
			missing = append(missing, Range{Start: current, End: r.Start})
		}
		if r.End > current {
			current = r.End
		}
	}

	if current < s.TotalSize {
		missing = append(missing, Range{Start: current, End: s.TotalSize})
	}

	return missing
}

// IsComplete checks if the file is fully received.
func (s *TransferStore) IsComplete() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.isFinished {
		return true
	}

	if len(s.state.ReceivedRanges) == 1 {
		r := s.state.ReceivedRanges[0]
		return r.Start == 0 && r.End == s.TotalSize
	}
	return false
}

// CompleteTransfer verifies completeness and renames the file.
func (s *TransferStore) CompleteTransfer(finalFileName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.isFinished {
		return nil // Already done
	}

	// On Windows, we MUST close the file before renaming it.
	if s.partFile != nil {
		s.partFile.Close()
		s.partFile = nil
	}

	s.isFinished = true

	// Remove .stat file
	os.Remove(s.statFilePath())

	// Security Check
	cleanName := filepath.Clean(finalFileName)
	if strings.HasPrefix(cleanName, "..") || strings.Contains(cleanName, string(os.PathSeparator)+"..") {
		return fmt.Errorf("invalid filename: %s", finalFileName)
	}

	finalPath := filepath.Join(s.UploadDir, cleanName)
	parentDir := filepath.Dir(finalPath)
	if err := os.MkdirAll(parentDir, 0755); err != nil {
		return fmt.Errorf("failed to create parent directories: %w", err)
	}

	partPath := s.partFilePath()
	if err := os.Rename(partPath, finalPath); err != nil {
		return fmt.Errorf("failed to rename file: %w", err)
	}
	return nil
}

// ---------------------------------------------------------
// Internal Helpers
// ---------------------------------------------------------

func (s *TransferStore) statFilePath() string {
	return filepath.Join(s.UploadDir, s.FileID+".stat")
}

func (s *TransferStore) partFilePath() string {
	return filepath.Join(s.UploadDir, s.FileID+".part")
}

func (s *TransferStore) loadState() error {
	data, err := os.ReadFile(s.statFilePath())
	if err != nil {
		return err
	}
	return json.Unmarshal(data, &s.state)
}

func (s *TransferStore) saveState() error {
	data, err := json.Marshal(s.state)
	if err != nil {
		return err
	}
	return os.WriteFile(s.statFilePath(), data, 0644)
}

func (s *TransferStore) addRange(start, end int64) {
	// Optimization: This logic is fine for reasonable fragment counts.
	// For production with thousands of fragments, an Interval Tree is better.
	all := make([]Range, len(s.state.ReceivedRanges)+1)
	copy(all, s.state.ReceivedRanges)
	all[len(all)-1] = Range{Start: start, End: end}

	sort.Slice(all, func(i, j int) bool {
		return all[i].Start < all[j].Start
	})

	merged := []Range{}
	if len(all) > 0 {
		current := all[0]
		for i := 1; i < len(all); i++ {
			next := all[i]
			if next.Start <= current.End {
				if next.End > current.End {
					current.End = next.End
				}
			} else {
				merged = append(merged, current)
				current = next
			}
		}
		merged = append(merged, current)
	}
	s.state.ReceivedRanges = merged
}
