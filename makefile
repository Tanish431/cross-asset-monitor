.PHONY: dev infra stop logs ingestion normalizer correlation momentum riskpremia gateway frontend build

# start all infrastructure (DB, Kafka, Redis)
infra:
	docker compose up -d
	@echo "waiting for kafka to be ready..."
	@sleep 5
	@echo "infrastructure ready"

stop:
	docker compose down

ingestion:
	go run services/ingestion/*.go

normalizer:
	go run services/normalizer/main.go

correlation:
	go run services/correlation/*.go

momentum:
	go run services/momentum/*.go

riskpremia:
	go run services/riskpremia/*.go

alerts:
	go run services/alerts/*.go

forwardreturns:
	go run services/forwardreturns/main.go

leadlag:
	go run services/leadlag/main.go

clustering:
	go run services/clustering/*.go

factorexposure:
	go run services/factorexposure/*.go

changepoint:
	go run services/changepoint/*.go

episodes:
	go run services/episodes/main.go

pca:
	go run services/pca/*.go

gateway:
	go run services/gateway/*.go

frontend:
	cd ../cam-frontend && npm run dev


# build all Go binaries into bin/
build:
	@mkdir -p bin
	go build -o bin/ingestion  ./services/ingestion
	go build -o bin/normalizer ./services/normalizer
	go build -o bin/correlation ./services/correlation
	go build -o bin/momentum   ./services/momentum
	go build -o bin/riskpremia ./services/riskpremia
	go build -o bin/gateway    ./services/gateway
	@echo "all binaries built in bin/"

# run the full backend pipeline (requires tmux)
dev-backend:
	@which tmux > /dev/null || (echo "install tmux: sudo pacman -S tmux" && exit 1)
	tmux new-session -d -s cam -n infra
	tmux send-keys -t cam "make infra" Enter
	tmux new-window -t cam -n gateway
	tmux send-keys -t cam:gateway "sleep 6 && make gateway" Enter
	tmux new-window -t cam -n normalizer
	tmux send-keys -t cam:normalizer "sleep 6 && make normalizer" Enter
	tmux new-window -t cam -n correlation
	tmux send-keys -t cam:correlation "sleep 6 && make correlation" Enter
	tmux new-window -t cam -n momentum
	tmux send-keys -t cam:momentum "sleep 6 && make momentum" Enter
	tmux new-window -t cam -n riskpremia
	tmux send-keys -t cam:riskpremia "sleep 6 && make riskpremia" Enter
	tmux new-window -t cam -n forwardreturns
	tmux send-keys -t cam:forwardreturns "sleep 6 && make forwardreturns" Enter
	tmux new-window -t cam -n leadlag
	tmux send-keys -t cam:leadlag "sleep 6 && make leadlag" Enter
	tmux new-window -t cam -n clustering
	tmux send-keys -t cam:clustering "sleep 6 && make clustering" Enter
	tmux new-window -t cam -n factorexposure
	tmux send-keys -t cam:factorexposure "sleep 6 && make factorexposure" Enter
	tmux new-window -t cam -n changepoint
	tmux send-keys -t cam:changepoint "sleep 6 && make changepoint" Enter
	tmux new-window -t cam -n episodes
	tmux send-keys -t cam:episodes "sleep 6 && make episodes" Enter
	tmux new-window -t cam -n ingestion
	tmux send-keys -t cam:ingestion "sleep 10 && make ingestion" Enter
	tmux attach -t cam
	@echo "all services started in tmux session 'cam'"

# run everything including frontend
dev:
	@which tmux > /dev/null || (echo "install tmux: sudo pacman -S tmux" && exit 1)
	tmux new-session -d -s cam -n infra
	tmux send-keys -t cam "make infra" Enter
	tmux new-window -t cam -n gateway
	tmux send-keys -t cam:gateway "sleep 6 && make gateway" Enter
	tmux new-window -t cam -n normalizer
	tmux send-keys -t cam:normalizer "sleep 6 && make normalizer" Enter
	tmux new-window -t cam -n correlation
	tmux send-keys -t cam:correlation "sleep 6 && make correlation" Enter
	tmux new-window -t cam -n momentum
	tmux send-keys -t cam:momentum "sleep 6 && make momentum" Enter
	tmux new-window -t cam -n riskpremia
	tmux send-keys -t cam:riskpremia "sleep 6 && make riskpremia" Enter
	tmux new-window -t cam -n forwardreturns
	tmux send-keys -t cam:forwardreturns "sleep 6 && make forwardreturns" Enter
	tmux new-window -t cam -n leadlag
	tmux send-keys -t cam:leadlag "sleep 6 && make leadlag" Enter
	tmux new-window -t cam -n clustering
	tmux send-keys -t cam:clustering "sleep 6 && make clustering" Enter
	tmux new-window -t cam -n factorexposure
	tmux send-keys -t cam:factorexposure "sleep 6 && make factorexposure" Enter
	tmux new-window -t cam -n changepoint
	tmux send-keys -t cam:changepoint "sleep 6 && make changepoint" Enter
	tmux new-window -t cam -n episodes
	tmux send-keys -t cam:episodes "sleep 6 && make episodes" Enter
	tmux new-window -t cam -n pca
	tmux send-keys -t cam:pca "sleep 6 && make pca" Enter
	tmux new-window -t cam -n ingestion
	tmux send-keys -t cam:ingestion "sleep 10 && make ingestion" Enter
	tmux new-window -t cam -n frontend
	tmux send-keys -t cam:frontend "sleep 6 && make frontend" Enter
	tmux attach -t cam
	@echo "full stack started in tmux session 'cam'"

# attach to running session
attach:
	tmux attach -t cam

# kill everything
kill:
	tmux kill-session -t cam 2>/dev/null || true
	docker compose down
	@echo "everything stopped"
