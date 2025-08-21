#!/bin/bash

echo "Starting Batch Management System..."
echo ""

# Function to check if port is in use
check_port() {
    local port=$1
    if command -v lsof >/dev/null 2>&1; then
        lsof -i :$port >/dev/null 2>&1
    elif command -v netstat >/dev/null 2>&1; then
        netstat -ln | grep :$port >/dev/null 2>&1
    else
        return 1
    fi
}

# Check if ports are available
if check_port 3005; then
    echo "Warning: Port 3005 is already in use"
fi

if check_port 5066; then
    echo "Warning: Port 5066 is already in use"
fi

echo "[1/2] Starting Server..."
node server.js &
SERVER_PID=$!
sleep 3

echo "[2/2] Starting Agent..."
cd agent
node agent-ws.js &
AGENT_PID=$!
cd ..

echo ""
echo "System started successfully!"
echo "Server: http://localhost:3005 (PID: $SERVER_PID)"
echo "Agent: WebSocket connection on port 5066 (PID: $AGENT_PID)"
echo ""
echo "Press Ctrl+C to stop both processes"

# Function to handle shutdown
cleanup() {
    echo ""
    echo "Shutting down..."
    kill $SERVER_PID 2>/dev/null
    kill $AGENT_PID 2>/dev/null
    echo "System stopped."
    exit 0
}

# Set trap for cleanup
trap cleanup INT TERM

# Wait for background processes
wait