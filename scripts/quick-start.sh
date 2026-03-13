#!/bin/bash

set -e

echo "========================================="
echo "PySpark Data Lakehouse - Quick Start"
echo "========================================="
echo ""

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "❌ Docker is not running. Please start Docker Desktop and try again."
    exit 1
fi

echo "✅ Docker is running"
echo ""

# Build images
echo "📦 Building Docker images..."
docker-compose build

echo ""
echo "🚀 Starting services..."
docker-compose up -d

echo ""
echo "⏳ Waiting for services to start (30 seconds)..."
sleep 30

# Check if Unity Catalog is healthy
echo ""
echo "🔍 Checking Unity Catalog health..."
if docker exec unity-catalog curl -f http://localhost:8080/api/2.1/unity-catalog/catalogs > /dev/null 2>&1; then
    echo "✅ Unity Catalog is healthy"
else
    echo "⚠️  Unity Catalog may not be ready yet. You can check logs with: docker-compose logs unity-catalog"
fi

# Initialize Unity Catalog
echo ""
echo "🎯 Initializing Unity Catalog..."
docker exec unity-catalog /scripts/init-uc.sh

echo ""
echo "========================================="
echo "✅ Setup Complete!"
echo "========================================="
echo ""
echo "Access your environment:"
echo ""
echo "  🎛️  Spark Master UI:   http://localhost:8088"
echo "  👁️  Spark App UI:      http://localhost:4040"
echo "  👷 Worker 1 UI:       http://localhost:8081"
echo "  👷 Worker 2 UI:       http://localhost:8082"
echo "  📋 Unity Catalog API: http://localhost:8080"
echo "  🖥️  Unity Catalog UI:  http://localhost:3000"
echo "  📨 Kafka (external):  localhost:9094"
echo ""
echo "Quick commands:"
echo ""
echo "  make shell           - Shell into Spark master"
echo "  make pyspark         - Start PySpark REPL"
echo "  make test            - Run tests"
echo "  make logs            - View logs"
echo "  make status          - Show service status"
echo "  make help            - Show all commands"
echo ""
echo "========================================="
