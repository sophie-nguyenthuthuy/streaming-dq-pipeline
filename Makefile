.PHONY: help venv install up down test producer consumer dashboard demo clean

PY ?= python3
VENV = .venv
BIN = $(VENV)/bin

help:
	@echo "make install    - create venv + install deps"
	@echo "make up         - start Redpanda (docker compose)"
	@echo "make down       - stop Redpanda"
	@echo "make test       - run offline Pandera unit tests (no Kafka needed)"
	@echo "make producer   - run the telemetry producer"
	@echo "make consumer   - run the DQ consumer (use ARGS=--reset to wipe metrics)"
	@echo "make dashboard  - launch the Streamlit dashboard on :8520"
	@echo "make clean      - remove data/ artifacts"

$(BIN)/python:
	$(PY) -m venv $(VENV)

install: $(BIN)/python
	$(BIN)/pip install -U pip
	$(BIN)/pip install -r requirements.txt

up:
	docker compose up -d
	@echo "Redpanda on localhost:19092 · console http://localhost:8089"

down:
	docker compose down

test:
	$(BIN)/python -m pytest -q

producer:
	$(BIN)/python -m pipeline.producer

consumer:
	$(BIN)/python -m pipeline.consumer $(ARGS)

dashboard:
	$(BIN)/streamlit run pipeline/dashboard.py --server.port 8520

demo: up
	@echo "Now run in 3 terminals: make consumer ARGS=--reset | make producer | make dashboard"

clean:
	rm -rf data
