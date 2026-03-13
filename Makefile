.PHONY: help build up down restart logs shell pyspark test test-unit test-integration test-delta test-iceberg test-coverage clean clean-all status validate init-uc dev setup

# Default target
help:
	@echo "PySpark Data Lakehouse - Available Commands"
	@echo "============================================"
	@echo "make build       - Build Docker images"
	@echo "make up          - Start all services"
	@echo "make down        - Stop all services"
	@echo "make restart     - Restart all services"
	@echo "make logs        - View logs (all services)"
	@echo "make logs-master - View Spark master logs"
	@echo "make logs-uc     - View Unity Catalog logs"
	@echo "make init-uc     - Initialize Unity Catalog"
	@echo "make shell       - Open bash shell in Spark master"
	@echo "make pyspark     - Start PySpark REPL"
	@echo "make test        - Run all tests"
	@echo "make test-unit   - Run unit tests only"
	@echo "make test-delta  - Run Delta Lake tests"
	@echo "make clean       - Stop and remove all containers, volumes"
	@echo "make status      - Show status of all services"

build:
	docker-compose build

up:
	docker-compose up -d
	@echo ""
	@echo "Services started! Access points:"
	@echo "  - Spark Master UI:   http://localhost:8088"
	@echo "  - Unity Catalog UI:  http://localhost:3000"
	@echo "  - Unity Catalog API: http://localhost:8080"
	@echo "  - Kafka (external):  localhost:9094"
	@echo ""
	@echo "Run 'make init-uc' to initialize Unity Catalog"

down:
	docker-compose down

restart:
	docker-compose restart

logs:
	docker-compose logs -f

logs-master:
	docker-compose logs -f spark-master

logs-worker-1:
	docker-compose logs -f spark-worker-1

logs-worker-2:
	docker-compose logs -f spark-worker-2

logs-uc:
	docker-compose logs -f unity-catalog

init-uc:
	@echo "Initializing Unity Catalog..."
	@sleep 5
	docker exec unity-catalog /scripts/init-uc.sh
	@echo "Unity Catalog initialized!"

shell:
	docker exec -it spark-master bash

shell-worker-1:
	docker exec -it spark-worker-1 bash

shell-worker-2:
	docker exec -it spark-worker-2 bash

pyspark:
	docker exec -it spark-master pyspark \
		--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension,org.apache.iceberg.spark.extensions.IcebergSparkSessionExtension \
		--conf spark.sql.catalog.unity=io.unitycatalog.spark.UCSingleCatalog \
		--conf spark.sql.catalog.unity.uri=http://unity-catalog:8080 \
		--conf spark.sql.defaultCatalog=unity

test:
	docker exec spark-master pytest -v

test-unit:
	docker exec spark-master pytest -v -m unit

test-integration:
	docker exec spark-master pytest -v -m integration

test-delta:
	docker exec spark-master pytest -v -m delta

test-iceberg:
	docker exec spark-master pytest -v -m iceberg

test-coverage:
	docker exec spark-master pytest --cov=. --cov-report=html --cov-report=term
	@echo "Coverage report generated at test-results/htmlcov/index.html"

clean:
	docker-compose down -v
	@echo "Removed all containers and volumes"

clean-all: clean
	docker rmi $$(docker images -q 'spark_spark-*') 2>/dev/null || true
	@echo "Removed all images"

status:
	@echo "Service Status:"
	@docker-compose ps

validate:
	@echo "Validating environment setup..."
	@docker exec spark-master python /scripts/init-spark-session.py

ui-master:
	@open http://localhost:8088 || xdg-open http://localhost:8088 || echo "Open http://localhost:8088"

ui-worker-1:
	@open http://localhost:8081 || xdg-open http://localhost:8081 || echo "Open http://localhost:8081"

ui-worker-2:
	@open http://localhost:8082 || xdg-open http://localhost:8082 || echo "Open http://localhost:8082"

ui-uc:
	@open http://localhost:3000 || xdg-open http://localhost:3000 || echo "Open http://localhost:3000"

# Development workflow
dev: up init-uc

# Full setup
setup: build up
	@echo "Waiting for services to start..."
	@sleep 10
	@make init-uc
	@echo ""
	@echo "Setup complete! Run 'make pyspark' to start a PySpark REPL"
