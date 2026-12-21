ZENSICAL := uvx zensical@0.1.6
PORT ?= 8000

.PHONY: run build-site

# Preview the docs at http://localhost:8000. Pages reload when you save.
# Use another port with: make run PORT=8001
run:
	$(ZENSICAL) serve --dev-addr localhost:$(PORT)

# Build the docs into site/ and fail on broken links, as CI does.
build-site:
	$(ZENSICAL) build --clean --strict
	uv run --no-project --python '>=3.11' scripts/check-docs.py
