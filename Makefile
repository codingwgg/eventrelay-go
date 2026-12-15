.PHONY: test race vet fmt check integration package up up-shared migrate migrate-shared down down-shared demo demo-down
.PHONY: demo-ui demo-ui-smoke
demo-ui:
	docker compose -f docker-compose.shared.yml -f docker-compose.demo.yml --profile demo up -d --build api demo-ui
demo-ui-smoke:
	python3 scripts/demo-ui-smoke.py
test:
	GOCACHE=/tmp/eventrelay-go-build go test ./...
race:
	GOCACHE=/tmp/eventrelay-go-build go test -race ./...
vet:
	GOCACHE=/tmp/eventrelay-go-build go vet ./...
integration:
	./scripts/integration.sh
package:
	./scripts/package.sh
fmt:
	gofmt -w cmd internal
check: fmt test race vet
up:
	docker compose -f docker-compose.shared.yml up -d --build
up-shared:
	$(MAKE) up
migrate:
	docker compose -f docker-compose.shared.yml --profile migrate run --rm migrate
migrate-shared:
	$(MAKE) migrate
down:
	docker compose -f docker-compose.shared.yml down
down-shared:
	$(MAKE) down
demo:
	docker compose -f docker-compose.shared.yml -f docker-compose.demo.yml --profile migrate run --rm migrate
	docker compose -f docker-compose.shared.yml -f docker-compose.demo.yml --profile demo up -d --build --force-recreate
	./scripts/demo.sh
demo-down:
	docker compose -f docker-compose.shared.yml -f docker-compose.demo.yml --profile demo down

.PHONY: preview preview-down preview-smoke
preview:
	bash scripts/preview.sh
preview-down:
	bash scripts/preview.sh down
preview-smoke:
	bash scripts/preview.sh smoke
