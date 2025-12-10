# File Transfer - Local Network File Sharing

A high-performance, resumable file transfer application for sending files and folders between devices on a local network. Features automatic peer discovery via mDNS, adaptive chunk sizing, and network adapter selection.

## Features

### Core Capabilities
- **Large File Support**: Transfer files of any size with optimized 16MB chunks
- **Folder Transfer**: Recursively transfer entire directory structures
- **Resumable Transfers**: Automatically resume interrupted transfers
- **Concurrent Upload**: 8 parallel workers for maximum throughput
- **Adaptive Chunking**: Automatically adjusts chunk size based on performance

### Network Discovery
- **Automatic Peer Discovery**: mDNS/Zeroconf-based service discovery
- **Continuous Discovery**: Periodic background scanning (every 10 seconds)
- **Network Adapter Selection**: Choose specific network interfaces for discovery
- **Cross-Network Support**: Discover peers on different network adapters (wired/wireless)

### Reliability
- **Connection Keepalive**: Prevents timeouts during large transfers
- **Flow Control**: Optimized gRPC settings for 32MB message sizes
- **Error Recovery**: Automatic retry with adaptive chunk size reduction
- **Peer Deduplication**: Handles node restarts without creating duplicate entries

## Installation

### Prerequisites
- Go 1.21 or later
- Network with multicast support (for mDNS discovery)

### Build
```bash
go build -o file-transfer ./cmd/file-transfer
```

Or use the Makefile:
```bash
make build
```

## Usage

### Operating Modes

#### 1. Node Mode (Receiver/Server)
Start a receiver node that listens for incoming file transfers:

```bash
./file-transfer --mode node
```

**Interactive Adapter Selection:**
When starting in node mode, you'll be prompted to select network adapters:
```
=== Network Adapter Selection ===
Available Network Adapters:
  1: Ethernet
     - 192.168.0.100
  2: Wi-Fi
     - 192.168.1.50
  0: Use all adapters (default)

Select adapter(s) by index (e.g., '1' or '1 2', or press Enter for all):
```

Options:
- Press **Enter** or **0**: Use all available adapters
- Enter **1**: Use only Ethernet
- Enter **2**: Use only Wi-Fi
- Enter **1 2**: Use both Ethernet and Wi-Fi

#### 2. Send Mode (Interactive Client)
Start an interactive shell to send files:

```bash
./file-transfer --mode send
```

**Discovery runs automatically in the background**, discovering peers every 10 seconds.

#### 3. Discovery Mode (Monitor)
View discovered peers in real-time:

```bash
./file-transfer --mode discover
```

### Interactive Shell Commands

Once in send mode, use these commands:

| Command | Description | Example |
|---------|-------------|---------|
| `r` | List available receivers (peers) | `r` |
| `rr` | Refresh and list receivers (force immediate discovery) | `rr` |
| `ri <index>` | Select a receiver by index | `ri 1` |
| `f` | List files and folders in current directory | `f` |
| `ft <index>` | Transfer file/folder to selected receiver | `ft 3` |
| `a` | List available network adapters | `a` |
| `ai <index>` | Select adapter(s) by index | `ai 1` or `ai 1 2` |
| `help` or `?` | Show help message | `help` |
| `exit` or `quit` | Exit the application | `exit` |

### Example Workflow

**On Receiver PC:**
```bash
./file-transfer --mode node
# Select network adapter (e.g., press 1 for Ethernet)
```

**On Sender PC:**
```bash
./file-transfer --mode send
```

**In the interactive shell:**
```
> r                    # List receivers
Available Receivers:
  1: DESKTOP-PC (192.168.0.100:50051)

> ri 1                 # Select receiver
Selected Receiver: DESKTOP-PC (192.168.0.100:50051)

> f                    # List files
Available Items:
  1: document.pdf
  2: photos [DIR]
  3: movie.mkv

> ft 3                 # Transfer movie.mkv
Transmitting File 'movie.mkv' -> DESKTOP-PC [192.168.0.100:50051]...
Transfer Complete!
```

### Network Adapter Selection (Dynamic)

If peers aren't discovered, you can switch network adapters on-the-fly:

```
> a                    # List adapters
Available Network Adapters:
  1: Ethernet
     - 192.168.0.50
  2: Wi-Fi
     - 192.168.1.50

> ai 2                 # Switch to Wi-Fi
Switching to adapter(s): Wi-Fi
Discovery service restarted with selected adapter(s)
Found 2 peer(s) on the new adapter(s)

> r                    # List discovered peers
Available Receivers:
  1: LAPTOP (192.168.1.100:50051)
  2: DESKTOP (192.168.1.101:50051)
```

## Configuration

### Command-Line Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--port` | 50051 | gRPC port for file transfer |
| `--mode` | node | Operating mode: `node`, `send`, or `discover` |
| `--upload-dir` | ./uploads | Directory to store received files (node mode only) |
| `--file` | - | Path to file to send (non-interactive mode) |
| `--target` | - | Target server address (non-interactive mode) |

### Non-Interactive Transfer

For scripting or automation:

```bash
# Send a single file
./file-transfer --mode send --file document.pdf --target 192.168.0.100:50051
```

## Technical Details

### Architecture

**Discovery Layer:**
- **Protocol**: mDNS (Multicast DNS) / Zeroconf
- **Service Name**: `_file-transfer._tcp`
- **Discovery Interval**: 10 seconds (automatic)
- **Timeout**: 3 seconds per lookup

**Transfer Layer:**
- **Protocol**: gRPC with client streaming
- **Chunk Size**: 1MB to 16MB (adaptive)
- **Workers**: 8 concurrent upload streams
- **Max Message Size**: 32MB
- **Flow Control Window**: 32MB per stream, 64MB per connection

**Reliability:**
- **Keepalive Pings**: Every 10 seconds (client)
- **Server Keepalive**: Every 60 seconds if idle
- **Hash Algorithm**: SHA-256 for file identification
- **Resume Support**: Tracks chunks via `.part` files

### File Storage

**Receiver Side:**
Files are stored in the `--upload-dir` (default: `./uploads`) directory:
- `.start` file: Metadata about the transfer (73 bytes)
- `.part` file: Partial file data
- Final file: Renamed from `.part` when transfer completes

### Performance

**Adaptive Chunk Sizing:**
- Starts at 1MB
- Increases to 2MB, 4MB, 8MB, 16MB based on success
- Decreases on failure to handle network issues

**Throughput:**
- 8 concurrent workers maximize network utilization
- Typical speeds: 50-100 MB/s on Gigabit Ethernet
- Scales well for large files (tested with 6GB+ files)

## Troubleshooting

### Peers Not Discovered

**Problem**: Running `r` shows "No peers found yet."

**Solutions:**
1. **Use manual refresh**: Run `rr` to force immediate discovery
2. **Check network adapter**: Run `a` to list adapters, then `ai <index>` to select the correct one
3. **Verify both devices are on same network**: Check IP addresses are in same subnet
4. **Check firewall**: Ensure port 50051 (TCP) and mDNS port 5353 (UDP) are open
5. **Wait**: Discovery runs every 10 seconds automatically

### Transfer Hangs

**Problem**: Transfer starts but doesn't progress past "Increasing chunk size to 16777216 bytes"

**Solutions:**
1. **Restart both sender and receiver**: Ensures latest code with flow control fixes
2. **Check logs**: Look for "Worker sending large chunk" messages
3. **Verify connectivity**: Ensure stable network connection
4. **Check disk space**: Receiver must have sufficient space

### Duplicate Peer Entries

**Problem**: After receiver restarts, same peer appears multiple times.

**Solution**: This has been fixed. Peers are now uniquely identified by `hostname:address:port`, so restarts replace old entries instead of creating duplicates.

### Cross-Network Discovery (Wired/Wireless)

**Problem**: PC on wired connection can't see laptop on Wi-Fi.

**Solutions:**
1. **Select all adapters**: Press Enter when prompted for adapter selection
2. **Or specify both**: Enter `1 2` to use both Ethernet and Wi-Fi adapters
3. **Dynamic switching**: Use `ai 1 2` in interactive mode to enable both adapters

## Development

### Project Structure
```
file-transfer/
├── cmd/file-transfer/     # Main application entry point
│   └── main.go
├── internal/
│   ├── cli/              # Interactive shell
│   │   └── shell.go
│   ├── client/           # Upload logic
│   │   ├── uploader.go
│   │   ├── worker.go
│   │   └── job_manager.go
│   ├── discovery/        # mDNS service discovery
│   │   ├── service.go
│   │   └── mdns.go
│   ├── network/          # Network adapter utilities
│   │   └── adapters.go
│   ├── grpc/            # gRPC server implementation
│   │   └── server.go
│   ├── server/          # File storage backend
│   │   └── store.go
│   └── fileutils/       # File operations
│       ├── hash.go
│       └── reader.go
└── proto/               # Protocol buffer definitions
    └── transfer.proto
```

### Building from Source

```bash
# Install dependencies
go mod download

# Generate protobuf code
make proto

# Build
make build

# Run tests
make test
```

## License

[Add your license here]

## Contributing

[Add contribution guidelines here]

## Credits

Built with:
- [gRPC](https://grpc.io/) - RPC framework
- [zeroconf](https://github.com/grandcat/zeroconf) - mDNS/Zeroconf implementation
- [Protocol Buffers](https://developers.google.com/protocol-buffers) - Serialization
