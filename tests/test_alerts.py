from include.alerts import (
    build_alert_events,
    format_slack_message,
    send_slack_message,
)


def test_alerts_cover_pipeline_failure_data_quality_and_cost():
    alerts = build_alert_events(
        failed_tasks=[
            {"task_id": "dbt_test_silver", "log_url": "https://airflow/logs/silver"}
        ],
        current_row_count=70,
        previous_row_count=100,
        freshness_breaches=[
            {
                "status": "warn",
                "test_name": "source_freshness:bronze",
                "message": "Source is stale",
            }
        ],
        daily_credits=2.5,
        row_drop_threshold_percent=25,
        daily_credits_threshold=2,
    )

    assert [alert["alert_type"] for alert in alerts] == [
        "pipeline_failure",
        "data_quality",
        "cost",
    ]
    assert "30.00% drop" in alerts[1]["details"]
    assert "Source freshness warn" in alerts[1]["details"]


def test_thresholds_alert_only_when_values_exceed_them():
    alerts = build_alert_events(
        failed_tasks=[],
        current_row_count=75,
        previous_row_count=100,
        freshness_breaches=[],
        daily_credits=2,
        row_drop_threshold_percent=25,
        daily_credits_threshold=2,
    )

    assert alerts == []


def test_slack_message_contains_run_dag_task_and_logs():
    message = format_slack_message(
        {
            "level": "DATA QUALITY",
            "task_id": "source_check",
            "details": "Source freshness warning",
        },
        run_id="manual__2026-12-16",
        dag_id="ebay_end_to_end_pipeline",
        log_url="https://airflow.example/logs/source_check",
    )

    assert "manual__2026-12-16" in message
    assert "ebay_end_to_end_pipeline" in message
    assert "source_check" in message
    assert "https://airflow.example/logs/source_check" in message


def test_slack_sender_posts_message_to_webhook(monkeypatch):
    received = {}

    class FakeResponse:
        text = "ok"

        def raise_for_status(self):
            pass

    def fake_post(url, json, timeout):
        received.update(url=url, payload=json, timeout=timeout)
        return FakeResponse()

    monkeypatch.setattr("include.alerts.requests.post", fake_post)
    send_slack_message("https://hooks.slack.invalid/test", "alert")

    assert received == {
        "url": "https://hooks.slack.invalid/test",
        "payload": {"text": "alert"},
        "timeout": 10,
    }
