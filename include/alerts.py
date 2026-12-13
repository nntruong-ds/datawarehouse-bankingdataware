"""
alerts.py — cảnh báo cho DAG fin_dwh_daily.

Gửi tin tới một incoming webhook nhận JSON {"text": ...} (Slack, Google Chat,
Mattermost, Discord qua /slack...). URL đọc từ biến môi trường ALERT_WEBHOOK_URL
(đặt trong .env); chưa đặt thì chỉ ghi log mức WARNING trong log của task.

  notify_failure     : on_failure_callback, task fail sau khi đã hết lượt retry
                       (vd circuit breaker assert_trial_balance ngắt)
  notify_dbt_warning : on_warning_callback của Cosmos, test hoặc source freshness
                       ở mức warn (vd đối soát giao dịch) mà task vẫn xanh
"""
from __future__ import annotations

import json
import logging
import os
import re
import urllib.request
from typing import Any

log = logging.getLogger(__name__)
ANSI_COLOR = re.compile(r"\x1b\[[0-9;]*m")  # mã màu trong log dbt (vd kết quả freshness)


def _send(text: str) -> None:
    text = ANSI_COLOR.sub("", text)
    log.warning(text)
    url = os.environ.get("ALERT_WEBHOOK_URL")
    if not url:
        return
    req = urllib.request.Request(
        url, data=json.dumps({"text": text}).encode(), headers={"Content-Type": "application/json"}
    )
    try:
        urllib.request.urlopen(req, timeout=10).close()
    except Exception:  # gửi cảnh báo hỏng không được làm hỏng task
        log.exception("Không gửi được cảnh báo tới ALERT_WEBHOOK_URL")


def _where(context: dict[str, Any]) -> str:
    ti = context["task_instance"]
    return f"{ti.dag_id} / {ti.task_id} (run {context['run_id']})"


def notify_failure(context: dict[str, Any]) -> None:
    _send(f"[FAIL] {_where(context)}: {context.get('exception')}")


def notify_dbt_warning(context: dict[str, Any]) -> None:
    # Cosmos (1.15) gọi callback sau MỌI lần chạy task source freshness, kể cả khi không
    # có cảnh báo nào -> danh sách rỗng thì bỏ qua, tránh tin rác mỗi ngày
    if not context.get("test_names"):
        return
    lines = [f"- {name}: {result}" for name, result in zip(context["test_names"], context["test_results"])]
    _send(f"[WARN] {_where(context)}: dbt có cảnh báo\n" + "\n".join(lines))
