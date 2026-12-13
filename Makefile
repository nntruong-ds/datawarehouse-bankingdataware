# Lệnh tắt cho dự án. Gõ `make` để xem danh sách.
# Cần: Ubuntu (hoặc WSL2), Docker, Python 3.10+. Airflow cần thêm Astro CLI.

VENV    := .venv
PY      := $(VENV)/bin/python
DBT_DIR := dags/dbt/fin_dwh
DBT     := cd $(DBT_DIR) && $(CURDIR)/$(VENV)/bin/dbt
BANKGEN := $(PY) include/data_generator/bankgen.py
COMPOSE := docker compose -f docker-compose.override.yml

.DEFAULT_GOAL := help
.PHONY: help demo up down seed build next-day imbalance docs lint test-dag airflow

help: ## Danh sách lệnh
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  make %-10s %s\n", $$1, $$2}'

demo: up seed build ## Từ đầu tới báo cáo: warehouse, 30 ngày dữ liệu, dbt build (XÓA dữ liệu demo cũ)

# File .env thật không nằm trong repo: tạo từ file mẫu nếu chưa có
.env:
	cp .env.example $@
$(DBT_DIR)/.env:
	cp $(DBT_DIR)/.env.example $@

$(VENV)/bin/dbt: requirements-dev.txt
	python3 -m venv $(VENV)
	$(VENV)/bin/pip install -q -r requirements-dev.txt
	touch $@

up: .env $(DBT_DIR)/.env ## Bật warehouse Postgres (localhost:5433), chờ tới khi sẵn sàng
	$(COMPOSE) up -d --wait

down: ## Tắt warehouse (giữ dữ liệu trong volume)
	$(COMPOSE) down

seed: $(VENV)/bin/dbt ## Xóa dữ liệu demo, sinh lại 30 ngày và nạp vào raw
	$(BANKGEN) reset-db
	$(BANKGEN) init --days 30 --force
	$(BANKGEN) load

build: $(VENV)/bin/dbt $(DBT_DIR)/.env ## dbt deps + dbt build (snapshot, model, test)
	$(DBT) deps
	$(DBT) build

next-day: $(VENV)/bin/dbt $(DBT_DIR)/.env ## Giả lập ngày làm việc tiếp theo: sinh, nạp, dbt build
	$(BANKGEN) next-day
	$(BANKGEN) load
	$(DBT) build

# Dấu "-": dbt build được chờ là FAIL (circuit breaker), không coi là lỗi của make
imbalance: $(VENV)/bin/dbt $(DBT_DIR)/.env ## Như next-day nhưng giữ lại 1 dòng Có: circuit breaker chặn báo cáo
	$(BANKGEN) next-day --inject-imbalance
	$(BANKGEN) load
	-$(DBT) build
	@echo "Sổ cái lệch như dự kiến. Chạy 'make next-day': dòng bị giữ lại về, sổ cân, build xanh."

docs: $(VENV)/bin/dbt $(DBT_DIR)/.env ## Tài liệu dbt (lineage, mô tả cột) tại http://localhost:8081; cần chạy build trước
	$(DBT) docs generate
	$(DBT) docs serve --port 8081

lint: $(VENV)/bin/dbt $(DBT_DIR)/.env ## SQLFluff như CI
	cd $(DBT_DIR) && $(CURDIR)/$(VENV)/bin/sqlfluff lint models tests

test-dag: ## Build image Airflow và test cấu trúc DAG như CI
	docker build -t fin-dwh .
	docker run --rm --entrypoint bash fin-dwh -c "airflow db migrate > /dev/null && pytest -q -p no:cacheprovider tests/dags"

airflow: .env ## Airflow tại http://localhost:8080 (tắt warehouse chạy riêng trước vì trùng cổng 5433)
	$(COMPOSE) down
	astro dev start
