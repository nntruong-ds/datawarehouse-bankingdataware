"""
Kiểm tra cấu trúc DAG fin_dwh_daily. Chạy TRONG image Airflow (job dag-tests của CI):

  docker build -t fin-dwh .
  docker run --rm --entrypoint bash fin-dwh -c "airflow db migrate > /dev/null && pytest -q -p no:cacheprovider tests/dags"

Cosmos dựng task từ `dbt ls` ngay lúc parse DAG, nên chỉ riêng việc import được DAG đã
kiểm chứng Dockerfile (venv dbt, package cài sẵn) và dbt project cùng lúc. Các test sau
khóa lại những thứ dự án dựa vào: circuit breaker phải đứng TRƯỚC bảng fact, không chỉ
tồn tại.
"""
from __future__ import annotations

import pytest
from airflow.models import DagBag

DAG_ID = "fin_dwh_daily"


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    return DagBag(include_examples=False)


@pytest.fixture(scope="module")
def dag(dagbag: DagBag):
    return dagbag.dags[DAG_ID]


def _upstream(dag, task_id: str) -> set[str]:
    return {t.task_id for t in dag.get_task(task_id).get_flat_relatives(upstream=True)}


def test_no_import_errors(dagbag: DagBag) -> None:
    assert dagbag.import_errors == {}
    assert DAG_ID in dagbag.dags


def test_circuit_breaker_runs_before_gl_fact(dag) -> None:
    # Test của staging sổ cái (assert_trial_balance, entry_id, một vế) phải chạy xong
    # trước khi fact sổ cái và các báo cáo được build
    for task_id in ["dbt.fct_gl_entries.run", "dbt.rpt_trial_balance_daily_run", "dbt.rpt_npl_ratio_daily_run"]:
        assert "dbt.stg_core__gl_entries.test" in _upstream(dag, task_id), task_id


def test_npl_report_waits_for_loan_history_tests(dag) -> None:
    # assert_loan_history_contiguous, assert_customer_single_debt_group gắn vào dim_loan_history
    assert "dbt.dim_loan_history.test" in _upstream(dag, "dbt.rpt_npl_ratio_daily_run")


def test_freshness_gates_staging(dag) -> None:
    assert "dbt.core_transactions_source" in _upstream(dag, "dbt.stg_core__transactions_run")
    assert "dbt.core_gl_entries_source" in _upstream(dag, "dbt.stg_core__gl_entries.run")


def test_dbt_runs_after_load(dag) -> None:
    assert {"generate_next_day", "load_raw"} <= _upstream(dag, "dbt.core_transactions_source")


def test_alerts_wired(dag) -> None:
    for task in dag.tasks:
        assert task.on_failure_callback, f"{task.task_id} thiếu on_failure_callback"
        if task.task_id.endswith(("test", "_source")):
            assert task.on_warning_callback, f"{task.task_id} thiếu on_warning_callback"
