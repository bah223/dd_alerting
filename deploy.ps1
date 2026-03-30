# DD Alerting Deployment Script for Windows
# Usage: .\deploy.ps1 [environment]

param(
    [string]$Environment = "production"
)

$ErrorActionPreference = "Stop"

Write-Host "🚀 Deploying DD Alerting to $Environment environment..." -ForegroundColor Cyan

# Check if Docker is installed
if (!(Get-Command docker -ErrorAction SilentlyContinue)) {
    Write-Host "❌ Docker is not installed" -ForegroundColor Red
    exit 1
}

if (!(Get-Command docker-compose -ErrorAction SilentlyContinue)) {
    Write-Host "❌ Docker Compose is not installed" -ForegroundColor Red
    exit 1
}

# Validate config files
Write-Host "📋 Validating configuration..." -ForegroundColor Yellow
if (!(Test-Path ".env")) {
    Write-Host "❌ .env file not found" -ForegroundColor Red
    exit 1
}

if (!(Test-Path "rules_config/providers.yaml")) {
    Write-Host "❌ rules_config/providers.yaml not found" -ForegroundColor Red
    exit 1
}

if (!(Test-Path "rules_config/rules.yaml")) {
    Write-Host "❌ rules_config/rules.yaml not found" -ForegroundColor Red
    exit 1
}

# Check if TBank is disabled
$content = Get-Content "rules_config/providers.yaml" -Raw
if ($content -match "client-tbank-xfer-adapter") {
    $tbankSection = $content -split "client-tbank-xfer-adapter" | Select-Object -Index 1
    if ($tbankSection -match "enabled:\s*false") {
        Write-Host "✅ TBank Transfer is disabled" -ForegroundColor Green
    } else {
        Write-Host "⚠️  Warning: TBank Transfer is still enabled" -ForegroundColor Yellow
    }
}

# Build and start
Write-Host "🔨 Building Docker images..." -ForegroundColor Yellow
docker-compose build --no-cache

Write-Host "🛑 Stopping existing containers..." -ForegroundColor Yellow
docker-compose down --remove-orphans

Write-Host "🚀 Starting services..." -ForegroundColor Yellow
docker-compose up -d

# Wait for health check
Write-Host "⏳ Waiting for health check..." -ForegroundColor Yellow
Start-Sleep -Seconds 10

# Check if container is healthy
$status = docker-compose ps
if ($status -match "healthy") {
    Write-Host "✅ Deployment successful!" -ForegroundColor Green
    Write-Host ""
    Write-Host "📊 Service Status:" -ForegroundColor Cyan
    docker-compose ps
    Write-Host ""
    Write-Host "📜 Recent logs:" -ForegroundColor Cyan
    docker-compose logs --tail=20 alerting
} else {
    Write-Host "⚠️  Container may still be starting..." -ForegroundColor Yellow
    Write-Host "📜 Logs:" -ForegroundColor Cyan
    docker-compose logs --tail=30 alerting
}

Write-Host ""
Write-Host "🎉 Deployment complete!" -ForegroundColor Green
Write-Host "🔗 Dashboard: http://localhost:8000/dashboard" -ForegroundColor Cyan
Write-Host "📚 API Docs: http://localhost:8000/docs" -ForegroundColor Cyan
