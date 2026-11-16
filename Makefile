.PHONY: build pack docs-config
build:
	mkdir -p bin
	go build -trimpath -o bin/scheduler-worker ./cmd/scheduler-worker

pack:
	bash scripts/pack.sh dist

docs-config:
	python3 scripts/gen-readme-config.py .
