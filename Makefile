IMAGE ?= de-workspace
RUN = docker run --rm --memory=4g --cpus=4 -v "$(CURDIR)":/workspace -v de-ivy-cache:/root/.ivy2

WEB_PORT ?= 3005
WEB_RUN = docker run --rm --init -u $(shell id -u):$(shell id -g) -e HOME=/tmp -v "$(CURDIR)/web":/web -w /web

.PHONY: build test test-one test-solutions lint data web-install web web-check web-test

build:
	docker build -t $(IMAGE) .

test:
	$(RUN) $(IMAGE) pytest

# Usage: make test-one T="tests/test_w01_pyspark_core.py -k large_baskets"
test-one:
	$(RUN) $(IMAGE) pytest $(T) -q -p no:cacheprovider

test-solutions:
	$(RUN) -e USE_SOLUTIONS=1 $(IMAGE) pytest

lint:
	$(RUN) $(IMAGE) ruff check .

data:
	python data/generate_data.py --rows-per-month 50000

# Portfolio website (Next.js in web/), run in Docker because Node is not on the host.
web-install:
	$(WEB_RUN) node:24-slim npm ci

# Open http://localhost:3005 (stop with Ctrl+C, or: docker stop portfolio-web)
web:
	$(WEB_RUN) --name portfolio-web -p $(WEB_PORT):$(WEB_PORT) node:24-slim npm run dev -- --port $(WEB_PORT)

web-check:
	$(WEB_RUN) node:24-slim sh -c "npm run lint && npm run build"

# Databricks connection tests (web/lib/databricks.ts). No network or token needed.
web-test:
	$(WEB_RUN) node:24-slim node --test --test-reporter=spec tests/databricks.test.mjs
