# Makefile

# Variables
PROTO_SRC = proto/transfer.proto
GO_OUT_DIR = .
MODULE_NAME = file-transfer

.PHONY: all gen clean init

# Default target
all: gen build

# Initialize the project (install tools)
init:
	@echo "Installing protobuf plugins..."
	go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
	@echo "Updating dependencies..."
	go mod tidy

# Generate Go code from Proto files
# We use module=$(MODULE_NAME) to strip the module prefix from the go_package
# This ensures file-transfer/internal/protocol -> internal/protocol
gen:
	@echo "Generating gRPC code..."
	@mkdir -p internal/protocol
	@rm -f proto/*.pb.go  # Clean up accidental files in proto/
	protoc --go_out=$(GO_OUT_DIR) --go_opt=module=$(MODULE_NAME) \
		--go-grpc_out=$(GO_OUT_DIR) --go-grpc_opt=module=$(MODULE_NAME) \
		$(PROTO_SRC)

# Build the binary
build:
	@echo "Building binary..."
	go build -o bin/file-transfer cmd/file-transfer/main.go
build-windows:
	@echo "Building binary..."
	GOOS=windows GOARCH=amd64 go build -o bin/file-transfer.exe cmd/file-transfer/main.go

# Clean build artifacts
clean:
	rm -rf bin/
	rm -f internal/protocol/*.pb.go
	rm -f proto/*.pb.go