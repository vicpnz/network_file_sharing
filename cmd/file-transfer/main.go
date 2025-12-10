package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	"file-transfer/internal/cli"
	"file-transfer/internal/client"
	"file-transfer/internal/discovery"
	"file-transfer/internal/network"

	// Provide an alias for the internal server package to avoid name conflict with google.golang.org/grpc
	ftServer "file-transfer/internal/grpc"
	"file-transfer/internal/protocol"
)

// promptAdapterSelection asks the user to select network adapters interactively.
// Returns the selected interfaces or nil if user chooses to use all adapters.
func promptAdapterSelection() []net.Interface {
	adapters, err := network.GetAvailableAdapters()
	if err != nil {
		log.Printf("Warning: Failed to get network adapters: %v", err)
		return nil
	}

	if len(adapters) == 0 {
		log.Println("No suitable network adapters found. Using default configuration.")
		return nil
	}

	fmt.Println("\n=== Network Adapter Selection ===")
	fmt.Println("Available Network Adapters:")
	for i, adapter := range adapters {
		fmt.Printf("  %d: %s\n", i+1, adapter.Name)
		for _, addr := range adapter.Addresses {
			fmt.Printf("     - %s\n", addr)
		}
	}
	fmt.Println("  0: Use all adapters (default)")
	fmt.Print("\nSelect adapter(s) by index (e.g., '1' or '1 2', or press Enter for all): ")

	reader := bufio.NewReader(os.Stdin)
	input, err := reader.ReadString('\n')
	if err != nil {
		log.Printf("Error reading input: %v", err)
		return nil
	}

	input = strings.TrimSpace(input)
	if input == "" || input == "0" {
		log.Println("Using all available network adapters")
		return nil
	}

	// Parse selected indices
	parts := strings.Fields(input)
	var indices []int
	for _, part := range parts {
		idx, err := strconv.Atoi(part)
		if err != nil || idx < 1 || idx > len(adapters) {
			log.Printf("Invalid adapter index: %s. Using all adapters.", part)
			return nil
		}
		indices = append(indices, adapters[idx-1].Index)
	}

	// Get the actual network interfaces
	ifaces, err := network.GetAdaptersByIndices(indices)
	if err != nil {
		log.Printf("Failed to get network interfaces: %v. Using all adapters.", err)
		return nil
	}

	fmt.Printf("Selected adapter(s): ")
	for i, idx := range indices {
		if i > 0 {
			fmt.Print(", ")
		}
		for _, adapter := range adapters {
			if adapter.Index == idx {
				fmt.Print(adapter.Name)
				break
			}
		}
	}
	fmt.Println()

	return ifaces
}

func main() {
	// 1. Parse Command Line Flags
	port := flag.Int("port", 50051, "The gRPC port to listen on")
	mode := flag.String("mode", "node", "Operation mode: 'node' (server), 'send' (client), 'discover' (list peers)")
	uploadDir := flag.String("upload-dir", "./uploads", "Directory to store received files")

	// Client flags
	filePath := flag.String("file", "", "Path to the file to send (optional for interactive mode)")
	targetAddr := flag.String("target", "", "Target server address host:port (optional for interactive mode)")

	flag.Parse()

	// Generate a unique Instance ID for this run
	instanceID := uuid.New().String()

	// 2. Setup Context with Cancellation (Graceful Shutdown)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// 3. Handle 'discover' Mode
	if *mode == "discover" {
		runDiscoveryMode(ctx, instanceID, *port, sigChan)
		return
	}

	// 4. Handle 'send' Mode
	if *mode == "send" {
		// Case A: One-shot transfer (legacy flags provided)
		if *filePath != "" && *targetAddr != "" {
			log.Printf("Starting Client: Uploading '%s' to '%s'...", *filePath, *targetAddr)
			// FIX: Added empty string for remotePath
			if err := client.Upload(ctx, *filePath, "", *targetAddr); err != nil {
				log.Fatalf("Upload failed: %v", err)
			}
			log.Println("Client finished successfully.")
			return
		}

		// Case B: Interactive Mode (flags missing)
		log.Println("Starting Interactive Client Mode...")

		// Initialize Discovery to find peers
		// We reuse the port configuration, though as a pure client we might not be listening.
		mdnsSvc, err := discovery.NewMDNSService(instanceID, *port)
		if err != nil {
			log.Fatalf("Failed to initialize discovery: %v", err)
		}

		// Start Discovery (Advertising + Browsing)
		if err := mdnsSvc.Start(ctx); err != nil {
			log.Fatalf("Failed to start discovery: %v", err)
		}
		defer mdnsSvc.Stop()

		// Give discovery a moment to warm up
		log.Println("Starting discovery... (peers will be discovered automatically)")
		log.Println("Note: Discovery runs continuously every 10 seconds. Use 'rr' to force refresh.")
		time.Sleep(1 * time.Second)

		// Check if we found any peers
		peers := mdnsSvc.Peers()
		if len(peers) > 0 {
			log.Printf("Discovery: Found %d peer(s) initially", len(peers))
		} else {
			log.Println("Discovery: No peers found yet. Use 'rr' command to refresh.")
		}

		// Run the Interactive Shell
		shell := cli.NewShell(mdnsSvc)
		shell.Run(ctx)
		return
	}

	// 5. Handle 'node' (Server) Mode
	// Ensure upload directory exists
	if err := os.MkdirAll(*uploadDir, 0755); err != nil {
		log.Fatalf("Failed to create upload directory: %v", err)
	}

	log.Printf("Starting Server (ID: %s) in [%s] mode on port %d...", instanceID[:8], *mode, *port)

	// --- Network Adapter Selection ---
	selectedInterfaces := promptAdapterSelection()

	// --- Discovery Service Setup ---
	// We start this early so we are visible while the server boots
	mdnsSvc, err := discovery.NewMDNSService(instanceID, *port)
	if err != nil {
		log.Printf("Warning: Failed to initialize discovery service: %v", err)
	} else {
		// Set selected interfaces if any
		if len(selectedInterfaces) > 0 {
			mdnsSvc.SetInterfaces(selectedInterfaces)
		}

		if err := mdnsSvc.Start(ctx); err != nil {
			log.Printf("Warning: Failed to start discovery advertisement: %v", err)
		} else {
			log.Println("Discovery service active (Advertising & Browsing)")
			defer mdnsSvc.Stop()
		}
	}

	// --- gRPC Server Setup ---
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	// Set max message sizes to support large chunks (up to 32MB)
	maxMsgSize := 32 * 1024 * 1024 // 32 MB

	// Configure keepalive enforcement to allow client keepalive pings
	kaep := keepalive.EnforcementPolicy{
		MinTime:             5 * time.Second, // Allow pings every 5 seconds
		PermitWithoutStream: true,            // Allow pings even when no active streams
	}

	// Configure server keepalive parameters
	kasp := keepalive.ServerParameters{
		Time:    60 * time.Second, // Send pings every 60 seconds if no activity
		Timeout: 10 * time.Second, // Wait 10 seconds for ping ack before closing connection
	}

	grpcServer := grpc.NewServer(
		grpc.MaxRecvMsgSize(maxMsgSize),
		grpc.MaxSendMsgSize(maxMsgSize),
		grpc.KeepaliveEnforcementPolicy(kaep),
		grpc.KeepaliveParams(kasp),
		grpc.InitialWindowSize(int32(maxMsgSize)),       // Initial flow control window per stream
		grpc.InitialConnWindowSize(int32(maxMsgSize*2)), // Connection-level flow control
	)
	transferService := ftServer.NewServer(*uploadDir)
	protocol.RegisterFileTransferServiceServer(grpcServer, transferService)

	go func() {
		log.Printf("gRPC server listening on :%d", *port)
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("Failed to serve: %v", err)
		}
	}()

	// 6. Main Loop / Wait for Shutdown
	sig := <-sigChan
	log.Printf("Received signal: %v. Initiating graceful shutdown...", sig)

	// Cleanup
	done := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
		log.Println("gRPC server stopped gracefully.")
	case <-time.After(5 * time.Second):
		log.Println("Graceful shutdown timed out. Forcing stop...")
		grpcServer.Stop()
	}

	if mdnsSvc != nil {
		mdnsSvc.Stop()
	}

	log.Println("Shutdown complete.")
}

// runDiscoveryMode runs the standalone discovery browser
func runDiscoveryMode(ctx context.Context, instanceID string, port int, sigChan chan os.Signal) {
	log.Printf("Starting Discovery Mode (ID: %s)... Press Ctrl+C to stop.", instanceID[:8])

	// Initialize Service
	svc, err := discovery.NewMDNSService(instanceID, port)
	if err != nil {
		log.Fatalf("Failed to create discovery service: %v", err)
	}

	// Start (Broadcasts existence and listens for others)
	if err := svc.Start(ctx); err != nil {
		log.Fatalf("Failed to start discovery: %v", err)
	}
	defer svc.Stop()

	// Ticker to print peers every few seconds
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-sigChan:
			log.Println("Stopping discovery...")
			return
		case <-ticker.C:
			peers := svc.Peers()
			fmt.Print("\033[H\033[2J") // Clear screen (ANSI)
			fmt.Printf("--- Discovered Peers (%d) ---\n", len(peers))
			for _, p := range peers {
				fmt.Printf("ID: %s | Host: %s | Addr: %s:%d\n", p.ID[:8], p.Hostname, p.Address, p.Port)
			}
			fmt.Println("\nScanning...")
		}
	}
}
