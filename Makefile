PYTHON ?= python3
VENV   ?= .venv
PY      = $(VENV)/bin/python
PIP     = $(VENV)/bin/pip

.PHONY: help venv test test-fast stress crash demo bench clean lint

help:
	@echo "lsmdb — make targets"
	@echo "  make venv       create venv + install dev deps"
	@echo "  make test       run the full test suite (pytest)"
	@echo "  make test-fast  run unit + a small oracle battery"
	@echo "  make crash      run only the SIGKILL/torn-tail crash tests"
	@echo "  make stress     run the large 200k-op oracle battery"
	@echo "  make demo       run the end-to-end demo"
	@echo "  make bench      run the throughput/latency benchmark"
	@echo "  make clean      remove caches + venv"

venv:
	$(PYTHON) -m venv $(VENV)
	$(PIP) install --upgrade pip
	$(PIP) install -r requirements-dev.txt

test:
	$(PY) -m pytest -q

test-fast:
	LSMDB_BATTERY_N=5000 $(PY) -m pytest -q

crash:
	$(PY) -m pytest tests/crash_test.py -q

stress:
	LSMDB_BATTERY_N=200000 $(PY) tests/oracle_test.py

demo:
	$(PY) demo.py

bench:
	$(PY) bench/bench.py --n 100000 --keyspace 50000

clean:
	rm -rf $(VENV) .pytest_cache **/__pycache__ __pycache__ lsmdb/__pycache__ tests/__pycache__
