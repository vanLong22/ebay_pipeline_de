import requests


def build_alert_events(
    failed_tasks,
    current_row_count,
    previous_row_count,
    freshness_breaches,
    daily_credits,
    row_drop_threshold_percent,
    daily_credits_threshold,
):
    alerts = []

    if failed_tasks:
        task_ids = [task["task_id"] for task in failed_tasks]
        alerts.append(
            {
                "alert_type": "pipeline_failure",
                "level": "PIPELINE FAILURE",
                "task_id": ", ".join(task_ids),
                "details": "Failed tasks: {}".format(", ".join(task_ids)),
                "log_url": failed_tasks[0].get("log_url", ""),
            }
        )

    quality_details = []
    if (
        current_row_count is not None
        and previous_row_count is not None
        and previous_row_count > 0
    ):
        drop_percent = (
            (previous_row_count - current_row_count) / previous_row_count
        ) * 100
        if drop_percent > row_drop_threshold_percent:
            quality_details.append(
                "Bronze row count fell from {} to {} ({:.2f}% drop; threshold: {}%).".format(
                    previous_row_count,
                    current_row_count,
                    drop_percent,
                    row_drop_threshold_percent,
                )
            )

    for breach in freshness_breaches:
        quality_details.append(
            "Source freshness {}: {}".format(
                breach.get("status", "breach"),
                breach.get("message") or breach.get("test_name", "source freshness"),
            )
        )

    if quality_details:
        alerts.append(
            {
                "alert_type": "data_quality",
                "level": "DATA QUALITY",
                "task_id": "notify",
                "details": " ".join(quality_details),
                "log_url": "",
            }
        )

    if daily_credits > daily_credits_threshold:
        alerts.append(
            {
                "alert_type": "cost",
                "level": "COST",
                "task_id": "notify",
                "details": "Daily warehouse credits were {:.4f} (threshold: {}).".format(
                    daily_credits,
                    daily_credits_threshold,
                ),
                "log_url": "",
            }
        )

    return alerts


def format_slack_message(alert, run_id, dag_id, log_url):
    return (
        "*{}*\n"
        "run_id: `{}`\n"
        "DAG: `{}`\n"
        "Task: `{}`\n"
        "Details: {}\n"
        "Logs: <{}|Open Airflow task log>"
    ).format(
        alert["level"],
        run_id,
        dag_id,
        alert["task_id"],
        alert["details"],
        log_url,
    )


def send_slack_message(webhook_url, message):
    response = requests.post(
        webhook_url,
        json={"text": message},
        timeout=10,
    )
    response.raise_for_status()
    if response.text.strip().lower() != "ok":
        raise RuntimeError("Slack webhook returned an unexpected response.")
