# Giky API media review provider for Apache Airflow

Use this third-party provider to wait for an existing [Giky API](https://gikyapi.com/) image or video task before routing the asset to a reviewer. The read-only hook checks one task UUID. The sensor reschedules while the task is pending and returns a compact XCom result when the task succeeds.

## Install and configure

1. Install the wheel from the [publisher's v0.1.0 prerelease](https://github.com/shisan12323/giky-api-airflow-media-review/releases/tag/v0.1.0) in an Airflow environment. The provider was tested against Apache Airflow 3.4.0.
2. Open Airflow's connection settings and create a connection named `giky_api_default` of type **Giky API Media Review**. Set the Password field to your Giky API key. Keep your key in the connection or your configured Airflow secrets backend. See the [Giky API documentation](https://gikyapi.com/docs/) for task access.
3. Add `GikyMediaReviewSensor` to a DAG and pass the UUID from the upstream job. Choose a polling interval and timeout appropriate to your task volume and limits.

```python
from giky_airflow_media_review.provider import GikyMediaReviewSensor

await_review = GikyMediaReviewSensor(
    task_id="await_giky_media_review",
    media_task_id="{{ dag_run.conf.giky_task_id }}",
    poke_interval=60,
    timeout=1800,
    retries=0,
)
```

The sensor defaults to reschedule mode. A successful task returns `{"taskId": "...", "state": "succeeded", "decision": "ready_for_review"}`. Failed tasks, manual-check requests and rate limits stop the sensor so a reviewer can investigate. The provider never creates or retries a generation job, and its output omits prompts, asset URLs, and credentials.

The [native verification](https://github.com/shisan12323/giky-api-claude-code/actions/runs/47605631446) installed the wheel, found it through Airflow's provider CLI, and ran nine sensor and hook tests using synthetic HTTP responses. Hosted Scheduler and live Giky API calls were outside that scope.
