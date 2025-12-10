#!/bin/bash

# usage: ./scripts/setup_test.sh

# Exit immediately if a command exits with a non-zero status
set -e

echo "=========================================="
echo "   File Transfer App - Test Setup"
echo "=========================================="

# 1. Build the Application
echo "--- 1. Building Application ---"
if [ ! -f "go.mod" ]; then
    echo "Error: Please run this script from the project root directory."
    exit 1
fi

mkdir -p bin
# Build explicitly for the current OS (Linux/WSL)
go build -o bin/file-transfer cmd/file-transfer/main.go
echo "✅ Build successful: bin/file-transfer"

# 2. Setup Sandbox Environments
echo "--- 2. Setting up Sandbox ---"

# Create directories only if they don't exist (mkdir -p is safe)
mkdir -p sandbox/sender
mkdir -p sandbox/receiver/uploads

# 3. Deploy "Instances" (Copy binaries)
echo "--- 3. Deploying Instances ---"
# We force copy (-f) the binary to overwrite the old one, but leave other files alone
cp -f bin/file-transfer sandbox/sender/
cp -f bin/file-transfer sandbox/receiver/

echo "✅ Deployed updated binary to sandbox/sender/"
echo "✅ Deployed updated binary to sandbox/receiver/"

# 4. Print Instructions
echo ""
echo "=========================================="
echo "   READY FOR MANUAL TESTING"
echo "=========================================="
echo ""
echo "Step 1: Add your test image."
echo "   Copy an image (e.g., image.png) into: ./sandbox/sender/"
echo "   (Existing files in sender/ have been preserved)"
echo ""
echo "Step 2: Start the Receiver (Terminal A)."
echo "   cd sandbox/receiver"
echo "   ./file-transfer -mode node -port 6000 -upload-dir ./uploads"
echo ""
echo "Step 3: Start the Sender (Terminal B)."
echo "   cd sandbox/sender"
echo "   ./file-transfer -mode send"
echo ""
echo "=========================================="