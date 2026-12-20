.PHONY: demo dashboard test bench kafka-up kafka-down

demo:        ## produce, process, kill -9 the processor, restart, verify exactly-once
	python -m gridstream.demo

dashboard:   ## same demo with the live dashboard at http://localhost:8501
	python -m gridstream.demo --duration 60 --dashboard

test:
	python -m pytest -q

bench:       ## processor throughput on a pre-generated log
	python scripts/bench.py 3600

kafka-up:    ## the same pipeline on Redpanda (Kafka API) in Docker
	docker compose up --build -d
	@echo "dashboard: http://localhost:8501   redpanda console: http://localhost:8080"

kafka-down:
	docker compose down -v
