BASE := docker/compose.yaml
EXT := docker/compose.ext.yaml

.PHONY: all
all: down up run

.PHONY: open
open:
	@open http://localhost:3000

.PHONY: ext
ext: down up-ext run-ext

# Each experiment has its own entry point under experiments/. run runs the upstream
# example scenario; gpu2023 replays the openb trace (downloaded unless --nodes and
# --pods name local files).
.PHONY: build
build: bin/example bin/gpu2023

bin/example: $(shell find . -name '*.go')
	go build -o bin/example ./experiments/example

bin/gpu2023: $(shell find . -name '*.go')
	go build -o bin/gpu2023 ./experiments/gpu2023

.PHONY: rebuild
rebuild:
	go build -o bin/example ./experiments/example
	go build -o bin/gpu2023 ./experiments/gpu2023

.PHONY: run
run: bin/example
	./bin/example --metrics-url=http://localhost:8428

.PHONY: run-ext
run-ext: bin/example
	./bin/example --metrics-url=http://localhost:8428 --external

.PHONY: run-gpu2023
run-gpu2023: bin/gpu2023
	./bin/gpu2023 --metrics-url=http://localhost:8428

.PHONY: up
up:
	docker compose -f $(BASE) up --build -d
# Wait for kube-scheduler to be ready
	@sleep 3

.PHONY: up-ext
up-ext:
	docker compose -f $(BASE) -f $(EXT) up --build -d
	@sleep 5

.PHONY: down
down:
	docker compose -f $(BASE) -f $(EXT) down

.PHONY: clean
clean: down
	rm -rf bin/ log/
