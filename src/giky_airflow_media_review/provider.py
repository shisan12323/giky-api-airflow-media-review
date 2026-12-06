"""Read-only Giky API media status integration for Apache Airflow."""
from uuid import UUID

import httpx
from airflow.sdk import BaseHook, BaseSensorOperator, PokeReturnValue
from airflow.sdk.exceptions import AirflowFailException

PENDING = {"queued", "submitting", "running"}
TERMINAL = {"succeeded", "failed", "needs_review"}
HTTP_ERRORS = {
    401: "Giky API key was rejected",
    403: "Giky API denied access to this task",
    404: "Giky API task was not found",
    429: "Giky API rate limit reached",
}


class GikyApiHook(BaseHook):
    """Read a single Giky API task through an Airflow connection's password."""

    conn_name_attr = "giky_conn_id"
    default_conn_name = "giky_api_default"
    conn_type = "giky_media_api"
    hook_name = "Giky API Media Review"

    def __init__(self, giky_conn_id: str = default_conn_name):
        super().__init__()
        self.giky_conn_id = giky_conn_id

    def get_conn(self) -> httpx.Client:
        key = self.get_connection(self.giky_conn_id).password
        if not key:
            raise AirflowFailException("Set the Giky API key in the connection password")
        return httpx.Client(
            base_url="https://gikyapi.com",
            headers={"Authorization": f"Bearer {key}", "Accept": "application/json"},
            timeout=8.0,
            follow_redirects=False,
            trust_env=False,
        )

    def get_status(self, media_task_id: str) -> dict[str, str]:
        try:
            expected = UUID(media_task_id)
        except (AttributeError, TypeError, ValueError):
            raise AirflowFailException("Enter a valid Giky task UUID") from None
        with self.get_conn() as connection:
            try:
                response = connection.get(f"/v1/tasks/{expected}")
            except httpx.RequestError:
                raise AirflowFailException("Giky API status lookup could not connect") from None
        if response.status_code != 200:
            raise AirflowFailException(HTTP_ERRORS.get(response.status_code, "Giky API status lookup failed"))
        try:
            payload = response.json()
            if not isinstance(payload, dict):
                raise ValueError
            actual = UUID(payload["id"])
            state = payload["status"]
            if not isinstance(state, str) or state not in PENDING | TERMINAL:
                raise ValueError
        except (AttributeError, KeyError, TypeError, ValueError):
            raise AirflowFailException("Giky API returned invalid task status") from None
        if actual != expected:
            raise AirflowFailException("Giky API returned a different task UUID")
        return {"taskId": str(actual), "state": state}


class GikyMediaReviewSensor(BaseSensorOperator):
    """Wait for an existing media task to be ready for a human reviewer."""

    template_fields = ("media_task_id",)

    def __init__(
        self,
        *,
        media_task_id: str,
        giky_conn_id: str = GikyApiHook.default_conn_name,
        mode: str = "reschedule",
        poke_interval: float = 60,
        timeout: float = 1800,
        **kwargs,
    ):
        super().__init__(mode=mode, poke_interval=poke_interval, timeout=timeout, **kwargs)
        self.media_task_id = media_task_id
        self.giky_conn_id = giky_conn_id

    def poke(self, context):
        outcome = GikyApiHook(self.giky_conn_id).get_status(self.media_task_id)
        if outcome["state"] in PENDING:
            return False
        if outcome["state"] == "needs_review":
            raise AirflowFailException("Giky API requires a manual task check")
        if outcome["state"] == "failed":
            raise AirflowFailException("Giky API media task failed")
        return PokeReturnValue(is_done=True, xcom_value={**outcome, "decision": "ready_for_review"})
