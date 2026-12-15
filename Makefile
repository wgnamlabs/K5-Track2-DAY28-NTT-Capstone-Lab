PYTHON ?= python3

COMMANDS = init-env models up core-up model-up verify verify-models model-keys sandbox-up verify-sandbox observe-up trace-up verify-observe test stop status
.PHONY: $(COMMANDS)

$(COMMANDS):
	$(PYTHON) scripts/lab.py $@
