FROM astrocrpublic.azurecr.io/runtime:3.3-11

# dbt cài trong venv riêng để không xung đột thư viện với Airflow.
# Cosmos gọi dbt qua đường dẫn này (dbt_executable_path trong DAG).
RUN python -m venv dbt_venv && \
    dbt_venv/bin/pip install --no-cache-dir "dbt-core==1.12.6" "dbt-postgres==1.11.0"

# Cài dbt packages MỘT LẦN lúc build image (lệnh FROM ở trên đã chép project vào image),
# để task không phải gọi `dbt deps` qua mạng mỗi lần chạy (install_dbt_deps=False trong DAG).
# Để ngoài dags/ vì astro dev mount đè thư mục dags/ lúc chạy.
ENV DBT_PACKAGES_INSTALL_PATH=/usr/local/airflow/dbt_packages
RUN cd dags/dbt/fin_dwh && /usr/local/airflow/dbt_venv/bin/dbt deps
