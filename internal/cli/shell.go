package cli

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"file-transfer/internal/client"
	"file-transfer/internal/discovery"
	"file-transfer/internal/network"
)

// Shell manages the interactive session state.
type Shell struct {
	discoverySvc discovery.Service

	// Cache for indexed access
	cachedPeers    []discovery.Peer
	cachedFiles    []string
	cachedAdapters []network.Adapter

	// User selections
	selectedPeer *discovery.Peer

	// Context for restarting discovery
	ctx context.Context
}

// NewShell creates a new interactive shell.
func NewShell(discoverySvc discovery.Service) *Shell {
	return &Shell{
		discoverySvc:   discoverySvc,
		cachedPeers:    make([]discovery.Peer, 0),
		cachedFiles:    make([]string, 0),
		cachedAdapters: make([]network.Adapter, 0),
	}
}

// Run starts the REPL loop.
func (s *Shell) Run(ctx context.Context) {
	s.ctx = ctx
	reader := bufio.NewReader(os.Stdin)

	fmt.Println("Interactive File Transfer Shell")
	fmt.Println("Type 'help' for a list of commands.")

	for {
		// 1. Prompt
		fmt.Print("\n> ")

		// 2. Read
		input, err := reader.ReadString('\n')
		if err != nil {
			fmt.Println("Error reading input:", err)
			break
		}

		input = strings.TrimSpace(input)
		parts := strings.Split(input, " ")
		cmd := parts[0]
		args := parts[1:]

		// 3. Eval
		switch cmd {
		case "r": // List Receivers
			s.listPeers()
		case "rr": // Refresh and list Receivers
			s.refreshPeers()
		case "ri": // Select Receiver Index
			if len(args) < 1 {
				fmt.Println("Usage: ri <index>")
				continue
			}
			s.selectPeer(args[0])
		case "f": // List Files
			s.listFiles()
		case "ft": // File Transfer
			if len(args) < 1 {
				fmt.Println("Usage: ft <file_index>")
				continue
			}
			s.transferFile(ctx, args[0])
		case "a": // List and select Adapters
			s.listAdapters()
		case "ai": // Select Adapter Index
			if len(args) < 1 {
				fmt.Println("Usage: ai <index> [index2 ...]")
				continue
			}
			s.selectAdapters(args)
		case "help", "?":
			s.printHelp()
		case "exit", "quit", "q":
			fmt.Println("Exiting shell...")
			return
		case "":
			continue
		default:
			fmt.Printf("Unknown command: '%s'. Type 'help' for commands.\n", cmd)
		}
	}
}

// listPeers fetches fresh peers from discovery and displays them.
func (s *Shell) listPeers() {
	// Update cache
	s.cachedPeers = s.discoverySvc.Peers()

	if len(s.cachedPeers) == 0 {
		fmt.Println("No peers found yet. (Make sure receivers are running with -mode node)")
		fmt.Println("Tip: Use 'rr' to force a refresh")
		return
	}

	fmt.Println("Available Receivers:")
	for i, p := range s.cachedPeers {
		// Index 1-based for user friendliness
		fmt.Printf("  %d: %s (%s:%d)\n", i+1, p.Hostname, p.Address, p.Port)
	}
}

// refreshPeers triggers an immediate discovery refresh and lists peers.
func (s *Shell) refreshPeers() {
	fmt.Println("Refreshing peer discovery...")

	// If we can access the MDNSService directly, trigger an immediate lookup
	if mdnsSvc, ok := s.discoverySvc.(*discovery.MDNSService); ok {
		mdnsSvc.TriggerLookup()
	}

	// Wait a moment for responses
	time.Sleep(2 * time.Second)

	// Now list the peers
	s.listPeers()
}

// selectPeer validates the index and stores the selected peer.
func (s *Shell) selectPeer(indexStr string) {
	idx, err := strconv.Atoi(indexStr)
	if err != nil || idx < 1 || idx > len(s.cachedPeers) {
		fmt.Println("Invalid receiver index. Use 'r' to see the list.")
		return
	}

	// Convert 1-based index back to 0-based
	p := s.cachedPeers[idx-1]
	s.selectedPeer = &p
	fmt.Printf("Selected Receiver: %s (%s:%d)\n", p.Hostname, p.Address, p.Port)
}

// listFiles scans the current directory for files AND directories.
func (s *Shell) listFiles() {
	entries, err := os.ReadDir(".")
	if err != nil {
		fmt.Printf("Failed to read directory: %v\n", err)
		return
	}

	s.cachedFiles = make([]string, 0)
	fmt.Println("Available Items:")

	count := 0
	for _, e := range entries {
		name := e.Name()
		displayName := name
		if e.IsDir() {
			displayName = name + " [DIR]"
		}

		s.cachedFiles = append(s.cachedFiles, name)
		count++
		fmt.Printf("  %d: %s\n", count, displayName)
	}

	if count == 0 {
		fmt.Println("No files found in current directory.")
	}
}

// transferFile initiates the upload to the selected peer.
func (s *Shell) transferFile(ctx context.Context, fileIndexStr string) {
	// 1. Validate Prerequisites
	if s.selectedPeer == nil {
		fmt.Println("Error: No receiver selected. Use 'r' then 'ri <index>' first.")
		return
	}

	// 2. Validate File Index
	idx, err := strconv.Atoi(fileIndexStr)
	if err != nil || idx < 1 || idx > len(s.cachedFiles) {
		fmt.Println("Invalid file index. Use 'f' to see the list.")
		return
	}

	fileName := s.cachedFiles[idx-1]
	targetAddr := fmt.Sprintf("%s:%d", s.selectedPeer.Address, s.selectedPeer.Port)

	// 3. Check if it is a Directory or File
	info, err := os.Stat(fileName)
	if err != nil {
		fmt.Printf("Error accessing file: %v\n", err)
		return
	}

	if info.IsDir() {
		// RECURSIVE FOLDER TRANSFER
		fmt.Printf("Transmitting Folder '%s' -> %s [%s]...\n", fileName, s.selectedPeer.Hostname, targetAddr)
		if err := client.UploadFolder(ctx, fileName, targetAddr); err != nil {
			fmt.Printf("Folder Transfer Failed: %v\n", err)
		} else {
			fmt.Println("Folder Transfer Complete!")
		}
	} else {
		// SINGLE FILE TRANSFER
		fmt.Printf("Transmitting File '%s' -> %s [%s]...\n", fileName, s.selectedPeer.Hostname, targetAddr)
		// We pass empty string as remotePath so it uses the default basename
		if err := client.Upload(ctx, fileName, "", targetAddr); err != nil {
			fmt.Printf("Transfer Failed: %v\n", err)
		} else {
			fmt.Println("Transfer Complete!")
		}
	}
}

func (s *Shell) printHelp() {
	fmt.Println("Commands:")
	fmt.Println("  r        - List available receivers (peers)")
	fmt.Println("  rr       - Refresh and list receivers (force immediate discovery)")
	fmt.Println("  ri <id>  - Select a receiver by index")
	fmt.Println("  f        - List files and folders in current directory")
	fmt.Println("  ft <id>  - Transfer file/folder index <id> to selected receiver")
	fmt.Println("  a        - List available network adapters")
	fmt.Println("  ai <id>  - Select adapter(s) by index (e.g., ai 1 or ai 1 2)")
	fmt.Println("  exit     - Quit the application")
}

// listAdapters fetches and displays available network adapters.
func (s *Shell) listAdapters() {
	adapters, err := network.GetAvailableAdapters()
	if err != nil {
		fmt.Printf("Failed to get network adapters: %v\n", err)
		return
	}

	s.cachedAdapters = adapters

	if len(adapters) == 0 {
		fmt.Println("No suitable network adapters found.")
		return
	}

	fmt.Println("Available Network Adapters:")
	for i, adapter := range adapters {
		fmt.Printf("  %d: %s\n", i+1, adapter.Name)
		for _, addr := range adapter.Addresses {
			fmt.Printf("     - %s\n", addr)
		}
	}
}

// selectAdapters validates the indices and restarts discovery on selected adapters.
func (s *Shell) selectAdapters(indexStrs []string) {
	if len(s.cachedAdapters) == 0 {
		fmt.Println("No adapters cached. Use 'a' to list adapters first.")
		return
	}

	var indices []int
	for _, idxStr := range indexStrs {
		idx, err := strconv.Atoi(idxStr)
		if err != nil || idx < 1 || idx > len(s.cachedAdapters) {
			fmt.Printf("Invalid adapter index: %s. Use 'a' to see the list.\n", idxStr)
			return
		}
		indices = append(indices, s.cachedAdapters[idx-1].Index)
	}

	// Get the actual network interfaces
	ifaces, err := network.GetAdaptersByIndices(indices)
	if err != nil {
		fmt.Printf("Failed to get network interfaces: %v\n", err)
		return
	}

	fmt.Printf("Switching to adapter(s): ")
	for i, idx := range indices {
		if i > 0 {
			fmt.Print(", ")
		}
		// Find adapter name by index
		for _, adapter := range s.cachedAdapters {
			if adapter.Index == idx {
				fmt.Print(adapter.Name)
				break
			}
		}
	}
	fmt.Println()

	// Cast to *MDNSService to access SetInterfaces method
	if mdnsSvc, ok := s.discoverySvc.(*discovery.MDNSService); ok {
		// Stop current discovery
		mdnsSvc.Stop()
		log.Println("Stopped discovery service")

		// Wait a moment for cleanup
		time.Sleep(500 * time.Millisecond)

		// Clear peer cache
		mdnsSvc.ClearPeers()
		s.cachedPeers = make([]discovery.Peer, 0)
		s.selectedPeer = nil

		// Set new interfaces
		mdnsSvc.SetInterfaces(ifaces)

		// Restart discovery with new interfaces
		if err := mdnsSvc.Start(s.ctx); err != nil {
			fmt.Printf("Failed to restart discovery: %v\n", err)
			return
		}

		fmt.Println("Discovery service restarted with selected adapter(s)")
		fmt.Println("Waiting for peer discovery... (3 seconds)")
		time.Sleep(3 * time.Second)

		// Check for new peers
		peers := mdnsSvc.Peers()
		if len(peers) > 0 {
			fmt.Printf("Found %d peer(s) on the new adapter(s)\n", len(peers))
		} else {
			fmt.Println("No peers found yet. Discovery will continue in background.")
		}
	} else {
		fmt.Println("Error: Discovery service does not support adapter selection")
	}
}
