PYTHON ?= python3

.PHONY: init-env models up model-up verify verify-models test stop status

init-env models up model-up verify verify-models test stop status:
	$(PYTHON) scripts/lab.py $@
