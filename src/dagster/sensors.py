"""
Dagster sensors — monitors pipeline runs and sends push (Pushover) and email alerts on failure.
Monitors: velib_pipeline_job, velib_cleanup_job
"""
import os

import requests

import dagster as dg
from src.dagster.assets import velib_cleanup_schedule, velib_schedule


def send_failure_email(run_id: str, job_name: str, error: str) -> None:
    """Sends a failure alert email via Resend API."""
    api_key = os.getenv("RESEND_API_KEY")
    if not api_key:
        return

    requests.post(
        "https://api.resend.com/emails",
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        },
        json={
            "from": "Dagster <alerts@julien-castellano.fr>",
            "to": [os.getenv("ALERT_EMAIL")],
            "subject": f"❌ Vélib Lakehouse — {job_name} Failed",
            "html": f"""
                <h2>Pipeline failure detected</h2>
                <p><strong>Job:</strong> {job_name}</p>
                <p><strong>Run ID:</strong> {run_id}</p>
                <p><strong>Error:</strong></p>
                <pre>{error}</pre>
            """,
        },
        timeout=10,
    )


def send_failure_push(run_id: str, job_name: str, error: str) -> None:
    """Sends a failure notification via Pushover; nothing while its keys are unset."""
    token, user = os.getenv("PUSHOVER_TOKEN"), os.getenv("PUSHOVER_USER")
    if not token or not user:
        return
    requests.post(
        "https://api.pushover.net/1/messages.json",
        data={
            "token": token,
            "user": user,
            "title": f"Vélib Lakehouse — {job_name} failed",
            # Pushover caps a message at 1024 characters
            "message": f"Run {run_id}\n{error}"[:1024],
        },
        timeout=10,
    ).raise_for_status()


@dg.run_failure_sensor(
    monitored_jobs=[
        velib_schedule.job,
        velib_cleanup_schedule.job,
    ]
)
def velib_failure_sensor(context: dg.RunFailureSensorContext):
    """Triggers on failure of velib_pipeline_job or velib_cleanup_job."""
    run_id, job_name = context.dagster_run.run_id, context.dagster_run.job_name
    error = context.failure_event.message if context.failure_event else "Unknown error"
    # A failing push still emails
    try:
        send_failure_push(run_id, job_name, error)
    finally:
        send_failure_email(run_id=run_id, job_name=job_name, error=error)