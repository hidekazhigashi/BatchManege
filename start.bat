@echo off
echo Starting Batch Management System...
echo.

echo [1/2] Starting Server...
start "Batch Server" cmd /k "node server.js"
timeout /t 3

echo [2/2] Starting Agent...
cd agent
start "Batch Agent" cmd /k "node agent-ws.js"
cd ..

echo.
echo System started successfully!
echo Server: http://localhost:3005
echo Agent: WebSocket connection on port 5066
echo.
pause