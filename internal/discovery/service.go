package discovery

import "context"

// Peer represents a remote instance of the file-transfer application.
type Peer struct {
	ID       string // Unique UUID for the instance
	Address  string // IP address (e.g., "192.168.1.5")
	Port     int    // The gRPC port the peer is listening on
	Hostname string // The machine's hostname
}

// Service defines the contract for discovering other instances on the network.
type Service interface {
	// Start begins the discovery process (broadcasting and listening).
	// It should run asynchronously.
	Start(ctx context.Context) error

	// Stop gracefully shuts down the discovery service.
	Stop()

	// Peers returns the current list of discovered peers.
	Peers() []Peer
}
