#!/bin/bash

# Initialize Unity Catalog with catalogs and schemas

set -e

UC_URL="http://localhost:8080"
API_BASE="${UC_URL}/api/2.1/unity-catalog"

echo "Waiting for Unity Catalog server to be ready..."
while ! wget -q --spider ${API_BASE}/catalogs 2>/dev/null; do
    echo "Waiting for Unity Catalog..."
    sleep 5
done

echo "Unity Catalog server is ready!"

# Helper function to create catalog
create_catalog() {
    local name=$1
    local comment=$2
    echo "Creating '$name' catalog..."
    wget -q -O- --post-data="{\"name\":\"$name\",\"comment\":\"$comment\"}" \
        --header='Content-Type: application/json' \
        ${API_BASE}/catalogs 2>/dev/null || echo "  (catalog may already exist)"
}

# Helper function to create schema
create_schema() {
    local catalog=$1
    local schema=$2
    local comment=$3
    echo "Creating schema '$catalog.$schema'..."
    wget -q -O- --post-data="{\"name\":\"$schema\",\"catalog_name\":\"$catalog\",\"comment\":\"$comment\"}" \
        --header='Content-Type: application/json' \
        ${API_BASE}/schemas 2>/dev/null || echo "  (schema may already exist)"
}

# Create main catalog and schemas
create_catalog "main" "Main catalog for data lakehouse"
create_schema "main" "bronze" "Bronze layer - raw data"
create_schema "main" "silver" "Silver layer - cleaned data"
create_schema "main" "gold" "Gold layer - aggregated data"
create_schema "main" "sandbox" "Sandbox for experimentation"

# Create Delta catalog
create_catalog "delta_catalog" "Delta Lake tables catalog"
create_schema "delta_catalog" "default" "Default schema for Delta tables"

# Create Iceberg catalog
create_catalog "iceberg_catalog" "Apache Iceberg tables catalog"
create_schema "iceberg_catalog" "default" "Default schema for Iceberg tables"

echo ""
echo "Unity Catalog initialization completed!"
