package network

import (
	"fmt"
	"net"
)

// Adapter represents a network interface adapter.
type Adapter struct {
	Index       int
	Name        string
	Addresses   []string
	IsUp        bool
	IsMulticast bool
}

// GetAvailableAdapters returns a list of network adapters that are suitable for mDNS.
func GetAvailableAdapters() ([]Adapter, error) {
	allIfaces, err := net.Interfaces()
	if err != nil {
		return nil, fmt.Errorf("failed to get network interfaces: %w", err)
	}

	var adapters []Adapter
	for _, iface := range allIfaces {
		// Only include interfaces that are UP and support MULTICAST
		if (iface.Flags&net.FlagUp) != 0 && (iface.Flags&net.FlagMulticast) != 0 {
			addrs, err := iface.Addrs()
			if err != nil {
				continue
			}

			// Extract IP addresses
			var ipAddrs []string
			for _, addr := range addrs {
				if ipNet, ok := addr.(*net.IPNet); ok {
					ipAddrs = append(ipAddrs, ipNet.IP.String())
				}
			}

			adapters = append(adapters, Adapter{
				Index:       iface.Index,
				Name:        iface.Name,
				Addresses:   ipAddrs,
				IsUp:        (iface.Flags & net.FlagUp) != 0,
				IsMulticast: (iface.Flags & net.FlagMulticast) != 0,
			})
		}
	}

	return adapters, nil
}

// GetAdapterByIndex returns a specific network interface by its index.
func GetAdapterByIndex(index int) (net.Interface, error) {
	iface, err := net.InterfaceByIndex(index)
	if err != nil {
		return net.Interface{}, fmt.Errorf("failed to get interface by index %d: %w", index, err)
	}
	return *iface, nil
}

// GetAdaptersByIndices returns multiple network interfaces by their indices.
func GetAdaptersByIndices(indices []int) ([]net.Interface, error) {
	var ifaces []net.Interface
	for _, index := range indices {
		iface, err := GetAdapterByIndex(index)
		if err != nil {
			return nil, err
		}
		ifaces = append(ifaces, iface)
	}
	return ifaces, nil
}
