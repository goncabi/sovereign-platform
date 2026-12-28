from airflow.providers.smtp.notifications.smtp import SmtpNotifier

# Sent once a task has failed for good, i.e. after its last retry.
# The error text is left out on purpose: it could contain the API token.
notify_failure = SmtpNotifier(
    to="{{ var.value.alert_email }}",
    subject="[sovereign-platform] FAILED: {{ ti.dag_id }} / {{ ti.task_id }}",
    html_content=(
        "<p>Run: {{ run_id }}<br>"
        "Map index: {{ ti.map_index }}<br>"
        "Attempts: {{ ti.try_number }}</p>"
        "<p>See the task log in Airflow for the error.</p>"
    ),
)