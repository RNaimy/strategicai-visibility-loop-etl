.PHONY: setup run test check clean
PYTHON = .venv/bin/python
setup:
	python3 -m venv .venv
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install --require-hashes -r requirements-lock.txt
	$(PYTHON) -m pip check
run:
	$(PYTHON) etl_merge.py
test:
	$(PYTHON) -m unittest discover -v
check: test run
	$(PYTHON) tests/verify_demo.py
clean:
	@echo "Keep private exports safe. Archive the configured output directory manually."
