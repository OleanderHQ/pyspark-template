# Local development stays on the host with uv:
#   uv sync
#   uv run python entrypoint.py
#
# Build deployment artifacts for Oleander-managed Spark.
# Outputs: out/pyfiles.zip, out/environment.tar.gz

PYFILES_CONFIG := $(wildcard spark-job.mk)
-include $(PYFILES_CONFIG)

# Match Oleander's Spark image: Python 3.12, on arm64 nodes. For your own
# Kubernetes cluster with amd64 nodes: make rebuild DOCKER_PLATFORM=linux/amd64
PYTHON_VERSION := 3.12
DOCKER_PLATFORM ?= linux/arm64
DOCKER_TARGET := artifact
OUT_DIR := out
PYFILES_MODULE ?= mylib
PYFILES_NAME := pyfiles.zip
PYFILES_PATH := $(OUT_DIR)/$(PYFILES_NAME)
PYFILES_SOURCES := $(shell find $(PYFILES_MODULE) -type f ! -path '*/__pycache__/*' ! -name '*.pyc' | sort)
ENVIRONMENT_NAME := environment.tar.gz
ENVIRONMENT_PATH := $(OUT_DIR)/$(ENVIRONMENT_NAME)

.PHONY: all clean rebuild pyfiles environment

all: pyfiles environment
	@echo "Artifacts ready at $(PYFILES_PATH) and $(ENVIRONMENT_PATH)"

pyfiles: $(PYFILES_PATH)
	@echo "Pyfiles ready at $(PYFILES_PATH)"

environment: $(ENVIRONMENT_PATH)
	@echo "Environment ready at $(ENVIRONMENT_PATH)"

$(OUT_DIR):
	mkdir -p $(OUT_DIR)

$(PYFILES_PATH): Makefile $(PYFILES_CONFIG) $(PYFILES_MODULE) $(PYFILES_SOURCES) | $(OUT_DIR)
	rm -f $@
	zip -rq $@ $(PYFILES_MODULE) -x '*/__pycache__/*' '*.pyc'

$(ENVIRONMENT_PATH): Makefile Dockerfile pyproject.toml uv.lock | $(OUT_DIR)
	docker build \
		--platform $(DOCKER_PLATFORM) \
		--build-arg PYTHON_VERSION=$(PYTHON_VERSION) \
		--target $(DOCKER_TARGET) \
		--output type=local,dest=$(OUT_DIR) \
		.

clean:
	rm -rf $(OUT_DIR)

rebuild: clean all
