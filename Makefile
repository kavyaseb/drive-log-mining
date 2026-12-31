# Streaming replay (docs/streaming-design.md). Needs Docker Desktop running with 8 GB of memory.
DOCKER ?= $(shell command -v docker 2>/dev/null || echo $(HOME)/.docker/bin/docker)
COMPOSE = $(DOCKER) compose -f streaming/docker-compose.yml
PY = .venv/bin/python

.PHONY: stream-up stream-jar stream-20k stream-smoke stream-down stream-clean

stream-jar:  ## build the Flink job inside a Maven container (no Java needed on the host)
	$(DOCKER) run --rm -v "$(CURDIR)/streaming/flink-job":/src -v drivelog-m2:/root/.m2 -w /src \
		maven:3.9.9-eclipse-temurin-17 mvn -q -B package

stream-up: stream-jar  ## build the job and start Redpanda, Flink and ClickHouse
	$(PY) -m drivelog stream-config
	$(COMPOSE) up -d --wait

stream-smoke:  ## 1 minute, 20 cars (2k msg/s): checks the whole path in about 2 minutes
	$(PY) -m drivelog stream-run --cars 20 --speedup 10 --minutes 1

stream-20k:  ## the headline run: 200 simulated cars x 10 Hz x 10x = 20k msg/s for 10 minutes
	$(PY) -m drivelog stream-run --cars 200 --speedup 10 --minutes 10

stream-down:  ## stop the stack (data volumes are kept)
	$(COMPOSE) down

stream-clean:  ## stop the stack and delete its volumes (topics, tables, checkpoints)
	$(COMPOSE) down -v
