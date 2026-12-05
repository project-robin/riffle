.PHONY: up down serve tunnel test bench bench-fast sample psql replay

up:            ## start Postgres
	docker compose up -d --wait postgres

down:
	docker compose down

serve:         ## API + DBOS workers on :8010
	uv run riffle serve --port 8010

tunnel:        ## public HTTPS for Clay: https://gtm-waterfall.antstudio.tech -> :8010
	cf tunnels run gtm-waterfall

test:
	uv run pytest -q

sample:        ## 500 synthetic leads -> data/sample_leads.csv
	uv run riffle sample --n 500

bench:         ## strategy comparison on simulated providers -> bench/results.md
	uv run riffle bench

bench-fast:
	uv run riffle bench --latency-scale 0

replay:        ## replay the dead-letter queue through the running server
	uv run riffle replay-dlq

psql:
	docker exec -it waterfall-postgres psql -U waterfall -d waterfall
