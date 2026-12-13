.PHONY: up down logs rerun inspect reset

up:        ## build and start everything
	docker compose up -d --build

down:      ## stop containers (data is kept)
	docker compose down

logs:      ## follow pipeline and simulator logs
	docker compose logs -f pipeline simulator

rerun:     ## run one extra pipeline cycle next to the running one
	docker compose run --rm pipeline python -m pipeline.main --once

inspect:   ## Delta history and time travel on silver.order_lines
	docker compose run --rm pipeline python -m pipeline.inspect_tables

reset:     ## stop and delete all data (Postgres volume, landing files, lake)
	docker compose down -v
	rm -rf ./data/landing ./data/lake ./data/control
