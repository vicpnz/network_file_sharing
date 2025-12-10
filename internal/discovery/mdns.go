package discovery

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"sync"
	"time"

	"github.com/grandcat/zeroconf"
)

const (
	serviceName     = "_file-transfer._tcp"
	domain          = "local."
	refreshInterval = 10 * time.Second // How often to refresh discovery
	lookupTimeout   = 3 * time.Second  // Timeout for each lookup
)

// MDNSService implements the Service interface using mDNS (Zeroconf).
type MDNSService struct {
	instanceID string
	port       int
	hostname   string

	server   *zeroconf.Server
	resolver *zeroconf.Resolver

	// peers map stores discovered peers by a unique key (hostname:address:port) to prevent duplicates.
	// This ensures that restarted nodes replace old entries instead of creating duplicates.
	peers map[string]Peer
	mu    sync.RWMutex

	// cancel function to stop the discovery context
	cancel context.CancelFunc

	// selectedInterfaces holds the network interfaces to use for discovery.
	// If nil, all available interfaces will be used.
	selectedInterfaces []net.Interface

	// lookupTrigger channel to manually trigger lookups
	lookupTrigger chan struct{}
}

// NewMDNSService creates a new discovery service instance.
// instanceID: Unique UUID for this node.
// port: The gRPC port we are listening on.
func NewMDNSService(instanceID string, port int) (*MDNSService, error) {
	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown-host"
	}

	return &MDNSService{
		instanceID:    instanceID,
		port:          port,
		hostname:      hostname,
		peers:         make(map[string]Peer),
		lookupTrigger: make(chan struct{}, 1),
	}, nil
}

// Start begins the advertising the local service and browsing for remote peers.
// It runs asynchronously until the context is canceled or Stop() is called.
func (s *MDNSService) Start(ctx context.Context) error {
	// Create a child context that we can cancel independently
	childCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel

	// 1. Resolve Interfaces Explicitly
	// By default (nil), zeroconf might bind to a virtual interface (Docker/WSL) and miss the LAN.
	// We gather all UP and MULTICAST-capable interfaces to ensure we broadcast on the physical network.
	var ifaces []net.Interface

	// Use selected interfaces if available, otherwise use all suitable interfaces
	if len(s.selectedInterfaces) > 0 {
		ifaces = s.selectedInterfaces
	} else {
		allIfaces, err := net.Interfaces()
		if err == nil {
			for _, i := range allIfaces {
				if (i.Flags&net.FlagUp) != 0 && (i.Flags&net.FlagMulticast) != 0 {
					ifaces = append(ifaces, i)
				}
			}
		}
	}

	if len(ifaces) > 0 {
		// Log for debugging: helps verify if we are binding to "Ethernet" or "Wi-Fi"
		names := ""
		for _, i := range ifaces {
			names += i.Name + " "
		}
		log.Printf("Discovery: Binding to interfaces: [ %s]", names)
	}

	// 2. Advertise (Server)
	txtRecords := []string{
		fmt.Sprintf("id=%s", s.instanceID),
		fmt.Sprintf("host=%s", s.hostname),
	}

	// Append a short ID to the name to ensure uniqueness when running multiple instances on one host.
	instanceName := fmt.Sprintf("FileTransfer-%s-%s", s.hostname, s.instanceID[:8])

	// Pass the explicit list of interfaces to Register
	server, err := zeroconf.Register(
		instanceName, // Instance Name
		serviceName,  // Service Type
		domain,       // Domain
		s.port,       // Port
		txtRecords,   // TXT Records
		ifaces,       // Interfaces (explicit list)
	)
	if err != nil {
		return fmt.Errorf("failed to register mDNS service: %w", err)
	}
	s.server = server
	log.Printf("Discovery: Advertising as '%s' on port %d", instanceName, s.port)

	// 3. Browse (Client)
	// We must also tell the Resolver to listen on these specific interfaces.
	resolverOptions := []zeroconf.ClientOption{}
	if len(ifaces) > 0 {
		resolverOptions = append(resolverOptions, zeroconf.SelectIfaces(ifaces))
	}

	resolver, err := zeroconf.NewResolver(resolverOptions...)
	if err != nil {
		return fmt.Errorf("failed to create mDNS resolver: %w", err)
	}
	s.resolver = resolver

	entries := make(chan *zeroconf.ServiceEntry)

	// Start browsing in background
	go func() {
		log.Printf("Discovery: Started browsing for service '%s' on domain '%s'", serviceName, domain)
		if err := resolver.Browse(childCtx, serviceName, domain, entries); err != nil {
			log.Printf("Discovery: Failed to browse: %v", err)
		}
		log.Println("Discovery: Browse stopped")
	}()

	// Consume discovered entries
	go s.processEntries(childCtx, entries)

	// Start periodic active lookup to ensure we discover existing peers
	go s.periodicLookup(childCtx, ifaces)

	return nil
}

// periodicLookup performs active mDNS lookups at regular intervals.
// This ensures we discover peers that were already running when we started.
func (s *MDNSService) periodicLookup(ctx context.Context, ifaces []net.Interface) {
	ticker := time.NewTicker(refreshInterval)
	defer ticker.Stop()

	// Do an immediate lookup on start
	s.performLookup(ctx, ifaces)

	for {
		select {
		case <-ctx.Done():
			log.Println("Discovery: Periodic lookup stopped")
			return
		case <-ticker.C:
			s.performLookup(ctx, ifaces)
		case <-s.lookupTrigger:
			log.Println("Discovery: Manual lookup triggered")
			s.performLookup(ctx, ifaces)
		}
	}
}

// performLookup does a one-time active lookup for services.
func (s *MDNSService) performLookup(ctx context.Context, ifaces []net.Interface) {
	lookupCtx, cancel := context.WithTimeout(ctx, lookupTimeout)
	defer cancel()

	// Create resolver with same interface options
	resolverOptions := []zeroconf.ClientOption{}
	if len(ifaces) > 0 {
		resolverOptions = append(resolverOptions, zeroconf.SelectIfaces(ifaces))
	}

	resolver, err := zeroconf.NewResolver(resolverOptions...)
	if err != nil {
		log.Printf("Discovery: Failed to create lookup resolver: %v", err)
		return
	}

	entries := make(chan *zeroconf.ServiceEntry)
	go func() {
		for entry := range entries {
			if entry != nil {
				s.handleEntry(entry)
			}
		}
	}()

	// Perform the lookup (this will trigger responses from all available services)
	if err := resolver.Browse(lookupCtx, serviceName, domain, entries); err != nil {
		if err != context.DeadlineExceeded && err != context.Canceled {
			log.Printf("Discovery: Lookup failed: %v", err)
		}
	}
}

// processEntries reads from the channel and updates the peers list.
func (s *MDNSService) processEntries(ctx context.Context, entries <-chan *zeroconf.ServiceEntry) {
	for {
		select {
		case <-ctx.Done():
			log.Println("Discovery: processEntries stopped (context done)")
			return
		case entry := <-entries:
			if entry == nil {
				continue
			}
			// log.Printf("Discovery: Received mDNS entry: %s", entry.Instance)
			s.handleEntry(entry)
		}
	}
}

// handleEntry parses a ServiceEntry and adds it to our peer list if valid.
func (s *MDNSService) handleEntry(entry *zeroconf.ServiceEntry) {
	// 1. Extract Metadata from TXT records
	var remoteID, remoteHost string

	for _, txt := range entry.Text {
		if len(txt) > 3 && txt[:3] == "id=" {
			remoteID = txt[3:]
		} else if len(txt) > 5 && txt[:5] == "host=" {
			remoteHost = txt[5:]
		}
	}

	// Ignore ourselves
	if remoteID == s.instanceID {
		return
	}

	// 2. Resolve Address (IPv4 preferred, then IPv6)
	// The entry might contain multiple IPs (e.g. [26.x.x.x, 192.168.0.x]).
	// We prioritize Private IPs (RFC 1918) like 192.168.* to avoid virtual adapters.
	var preferredIP net.IP

	for _, ip := range entry.AddrIPv4 {
		if ip.IsPrivate() {
			preferredIP = ip
			break
		}
	}

	// If no private IP found, fallback to the first available IPv4
	if preferredIP == nil && len(entry.AddrIPv4) > 0 {
		preferredIP = entry.AddrIPv4[0]
	}

	var addr string
	if preferredIP != nil {
		addr = preferredIP.String()
	} else if len(entry.AddrIPv6) > 0 {
		// Format IPv6 address with brackets for gRPC dialing
		addr = fmt.Sprintf("[%s]", entry.AddrIPv6[0].String())
	} else {
		// No usable address found
		return
	}

	// Ignore incomplete entries
	if remoteID == "" {
		return
	}

	// 3. Build Peer Struct
	peer := Peer{
		ID:       remoteID,
		Address:  addr,
		Port:     entry.Port,
		Hostname: remoteHost,
	}
	if peer.Hostname == "" {
		peer.Hostname = entry.HostName
	}

	// 4. Update Map Thread-Safely
	// Use a unique key based on hostname:address:port to avoid duplicates when nodes restart
	peerKey := fmt.Sprintf("%s:%s:%d", peer.Hostname, peer.Address, peer.Port)

	s.mu.Lock()
	_, exists := s.peers[peerKey]
	s.peers[peerKey] = peer
	s.mu.Unlock()

	if !exists {
		log.Printf("Discovery: Found new peer %s (%s) at %s:%d", peer.Hostname, peer.ID[:8], peer.Address, peer.Port)
	}
}

// Peers returns a snapshot of the currently discovered peers.
func (s *MDNSService) Peers() []Peer {
	s.mu.RLock()
	defer s.mu.RUnlock()

	list := make([]Peer, 0, len(s.peers))
	for _, p := range s.peers {
		list = append(list, p)
	}
	return list
}

// Stop shuts down the advertisement and the resolver.
func (s *MDNSService) Stop() {
	// Cancel the context to stop browsing
	if s.cancel != nil {
		s.cancel()
		s.cancel = nil
	}

	// Shutdown the server
	if s.server != nil {
		s.server.Shutdown()
		s.server = nil
	}

	// Clear resolver reference
	s.resolver = nil

	log.Println("Discovery: Service stopped")
}

// SetInterfaces sets the network interfaces to use for discovery.
// This must be called before Start() or after Stop() and before Start() again.
func (s *MDNSService) SetInterfaces(interfaces []net.Interface) {
	s.selectedInterfaces = interfaces
}

// ClearPeers removes all discovered peers from the cache.
// Useful when switching network adapters to get fresh peer list.
func (s *MDNSService) ClearPeers() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.peers = make(map[string]Peer)
	log.Println("Discovery: Peer cache cleared")
}

// TriggerLookup manually triggers an immediate discovery lookup.
// This is useful when the user wants to refresh the peer list on demand.
func (s *MDNSService) TriggerLookup() {
	select {
	case s.lookupTrigger <- struct{}{}:
		// Trigger sent successfully
	default:
		// Channel already has a pending trigger, skip
	}
}
