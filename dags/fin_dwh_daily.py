"""
DAG fin_dwh_daily — chạy mỗi sáng:

  1. generate_next_day : sinh dữ liệu ngày mới (giả lập hệ thống nguồn đẩy file)
  2. load_raw          : nạp file đến hạn vào schema raw
  3. dbt (Cosmos)      : mỗi snapshot/model dbt thành 1 task; test của model
                         chạy NGAY SAU model đó (TestBehavior.AFTER_EACH).
                         Test fail -> các task phía sau không chạy (circuit breaker).

Đặt trong thư mục dags/ của project Astro; dbt project nằm ở dags/dbt/fin_dwh.
"""
from __future__ import annotations

import os
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, chain, dag
from cosmos import (
    DbtTaskGroup,
    ExecutionConfig,
    ExecutionMode,
    LoadMode,
    ProfileConfig,
    ProjectConfig,
    RenderConfig,
    SourceRenderingBehavior,
    TestBehavior,
)
from pendulum import datetime

from include.alerts import notify_dbt_warning, notify_failure

DAGS_DIR = Path(__file__).parent
DBT_PROJECT_PATH = Path(os.environ.get("DBT_PROJECT_PATH", DAGS_DIR / "dbt" / "fin_dwh"))
DBT_EXECUTABLE = os.environ.get("DBT_EXECUTABLE_PATH", "/usr/local/airflow/dbt_venv/bin/dbt")
BANKGEN = os.environ.get("BANKGEN_SCRIPT", "/usr/local/airflow/include/data_generator/bankgen.py")

project_config = ProjectConfig(
    dbt_project_path=DBT_PROJECT_PATH,
    # Package (dbt_expectations) đã cài sẵn trong image lúc build (xem Dockerfile).
    # True thì Cosmos chạy `dbt deps` qua mạng mỗi lần parse DAG và ở MỌI task.
    install_dbt_deps=False,
)

profile_config = ProfileConfig(
    profile_name="fin_dwh",
    target_name="dev",
    # Dùng chính profiles.yml của project; host/port/mật khẩu đọc từ biến môi trường (.env)
    profiles_yml_filepath=DBT_PROJECT_PATH / "profiles.yml",
)

execution_config = ExecutionConfig(
    execution_mode=ExecutionMode.LOCAL,
    dbt_executable_path=DBT_EXECUTABLE,  # dbt cài trong venv riêng (xem Dockerfile)
)

render_config = RenderConfig(
    load_method=LoadMode.DBT_LS,
    test_behavior=TestBehavior.AFTER_EACH,
    # Test tham chiếu nhiều model (vd đối soát stg <-> fct) chạy SAU KHI mọi model
    # cha đã build xong, thay vì bị gắn vào model cha đầu tiên.
    should_detach_multiple_parents_tests=True,
    # Nguồn có cấu hình freshness (transactions, gl_entries) thành task `dbt source
    # freshness` đứng trước staging: quá error_after (54 giờ không có dữ liệu mới)
    # thì mọi model phía sau bị bỏ qua, báo cáo cũ không bị build lại như số mới.
    source_rendering_behavior=SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS,
)


@dag(
    dag_id="fin_dwh_daily",
    schedule="15 6 * * *",  # 06:15 mỗi ngày theo giờ Việt Nam (múi giờ lấy từ start_date)
    start_date=datetime(2026, 10, 1, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    # Fail sau khi hết lượt retry -> gửi cảnh báo (include/alerts.py, ALERT_WEBHOOK_URL)
    default_args={"retries": 1, "on_failure_callback": notify_failure},
    tags=["dbt", "finance", "governance"],
    doc_md=__doc__,
    params={
        # Bật khi Trigger DAG để thử circuit breaker: sổ cái sẽ lệch, báo cáo không chạy
        "inject_imbalance": Param(False, type="boolean", description="Cố tình làm lệch sổ cái"),
    },
)
def fin_dwh_daily():
    generate_next_day = BashOperator(
        task_id="generate_next_day",
        bash_command=(
            # run_id: clear / chạy lại cùng DAG run thì không sinh thêm ngày
            f"python {BANKGEN} next-day --run-id '{{{{ run_id }}}}'"
            "{{ ' --inject-imbalance' if params.inject_imbalance else '' }}"
        ),
    )

    load_raw = BashOperator(
        task_id="load_raw",
        bash_command=f"python {BANKGEN} load",
    )

    transform = DbtTaskGroup(
        group_id="dbt",
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        render_config=render_config,
        # Test/freshness mức warn không làm task fail, nên phải báo riêng
        on_warning_callback=notify_dbt_warning,
    )

    chain(generate_next_day, load_raw, transform)


fin_dwh_daily()
