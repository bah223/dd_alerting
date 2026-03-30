#!/bin/bash
# DD Alerting Deployment Script
# Usage: ./deploy.sh [environment]

set -e

ENV=${1:-production}
echo "🚀 Deploying DD Alerting to $ENV environment..."

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Check if docker is installed
if ! command -v docker &> /dev/null; then
    echo -e "${RED}❌ Docker is not installed${NC}"
    exit 1
fi

if ! command -v docker-compose &> /dev/null; then
    echo -e "${RED}❌ Docker Compose is not installed${NC}"
    exit 1
fi

# Validate config files
echo "📋 Validating configuration..."
if [ ! -f ".env" ]; then
    echo -e "${RED}❌ .env file not found${NC}"
    exit 1
fi

if [ ! -f "rules_config/providers.yaml" ]; then
    echo -e "${RED}❌ rules_config/providers.yaml not found${NC}"
    exit 1
fi

if [ ! -f "rules_config/rules.yaml" ]; then
    echo -e "${RED}❌ rules_config/rules.yaml not found${NC}"
    exit 1
fi

# Check if TBank is disabled (should be disabled)
if grep -q "client-tbank-xfer-adapter" rules_config/providers.yaml; then
    if grep -A 5 "client-tbank-xfer-adapter" rules_config/providers.yaml | grep -q "enabled: false"; then
        echo -e "${GREEN}✅ TBank Transfer is disabled${NC}"
    else
        echo -e "${YELLOW}⚠️  Warning: TBank Transfer is still enabled${NC}"
    fi
fi

# Pull latest changes if in git repo
if [ -d ".git" ]; then
    echo "📥 Pulling latest changes..."
    git pull origin main || echo -e "${YELLOW}⚠️  Could not pull changes${NC}"
fi

# Build and start
echo "🔨 Building Docker images..."
docker-compose build --no-cache

echo "🛑 Stopping existing containers..."
docker-compose down --remove-orphans

echo "🚀 Starting services..."
docker-compose up -d

# Wait for health check
echo "⏳ Waiting for health check..."
sleep 10

# Check if container is healthy
if docker-compose ps | grep -q "healthy"; then
    echo -e "${GREEN}✅ Deployment successful!${NC}"
    echo ""
    echo "📊 Service Status:"
    docker-compose ps
    echo ""
    echo "📜 Recent logs:"
    docker-compose logs --tail=20 alerting
else
    echo -e "${YELLOW}⚠️  Container may still be starting...${NC}"
    echo "📜 Logs:"
    docker-compose logs --tail=30 alerting
fi

echo ""
echo -e "${GREEN}🎉 Deployment complete!${NC}"
echo "🔗 Dashboard: http://localhost:8000/dashboard"
echo "📚 API Docs: http://localhost:8000/docs"
