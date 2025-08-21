# PowerShell startup script for Batch Management System

Write-Host "Starting Batch Management System..." -ForegroundColor Green
Write-Host ""

# Function to check if port is in use
function Test-Port {
    param([int]$Port)
    try {
        $connection = Test-NetConnection -ComputerName localhost -Port $Port -WarningAction SilentlyContinue -ErrorAction SilentlyContinue
        return $connection.TcpTestSucceeded
    } catch {
        try {
            $listener = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Any, $Port)
            $listener.Start()
            $listener.Stop()
            return $false
        } catch {
            return $true
        }
    }
}

# Check if ports are available
if (Test-Port -Port 3005) {
    Write-Host "Warning: Port 3005 is already in use" -ForegroundColor Yellow
}

if (Test-Port -Port 5066) {
    Write-Host "Warning: Port 5066 is already in use" -ForegroundColor Yellow
}

Write-Host "[1/2] Starting Server..." -ForegroundColor Cyan
$serverJob = Start-Job -ScriptBlock { 
    Set-Location $using:PWD
    node server.js 
}
Start-Sleep -Seconds 3

Write-Host "[2/2] Starting Agent..." -ForegroundColor Cyan
$agentJob = Start-Job -ScriptBlock { 
    Set-Location "$using:PWD\agent"
    node agent-ws.js 
}

Write-Host ""
Write-Host "System started successfully!" -ForegroundColor Green
Write-Host "Server: http://localhost:3005 (Job ID: $($serverJob.Id))"
Write-Host "Agent: WebSocket connection on port 5066 (Job ID: $($agentJob.Id))"
Write-Host ""
Write-Host "Press Ctrl+C to stop both processes" -ForegroundColor Yellow

try {
    # Wait for jobs to complete or user interruption
    Wait-Job -Job $serverJob, $agentJob
} catch {
    Write-Host ""
    Write-Host "Shutting down..." -ForegroundColor Red
} finally {
    # Cleanup jobs
    Stop-Job -Job $serverJob, $agentJob -ErrorAction SilentlyContinue
    Remove-Job -Job $serverJob, $agentJob -Force -ErrorAction SilentlyContinue
    Write-Host "System stopped." -ForegroundColor Green
}