import json
from importlib.metadata import entry_points

from airflow.sdk.exceptions import AirflowFailException
from airflow.sdk import DAG
import httpx
import pendulum
import pytest

from giky_airflow_media_review.provider import GikyApiHook, GikyMediaReviewSensor

TASK = "5f08bede-d94c-4b79-8933-43d86a322ce9"


def build_sensor():
    with DAG(dag_id="giky_media_review_test", schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="UTC")):
        sensor = GikyMediaReviewSensor(task_id="await_media_review", media_task_id=TASK, retries=0)
    return sensor


def mock_http(monkeypatch, status, body):
    calls = []
    def fake_send(request):
        calls.append(request)
        return httpx.Response(status, json=body)
    def fake_get_conn(self):
        return httpx.Client(base_url="https://gikyapi.com", transport=httpx.MockTransport(fake_send),
                            headers={"Authorization": "Bearer synthetic"})
    monkeypatch.setattr(GikyApiHook, "get_conn", fake_get_conn)
    return calls


def test_native_provider_metadata_and_sensor_defaults():
    entry = next(e for e in entry_points(group="apache_airflow_provider")
                 if e.value == "giky_airflow_media_review.info:get_provider_info")
    source = entry.load()()
    assert source["package-name"] == "airflow-provider-giky-media-review"
    assert source["connection-types"][0]["connection-type"] == "giky_media_api"
    assert build_sensor().mode == "reschedule"


def test_poke_returns_sanitized_xcom(monkeypatch):
    calls = mock_http(monkeypatch, 200, {"id": TASK, "status": "succeeded", "secret": "synthetic payload"})
    result = build_sensor().poke({})
    assert result.is_done is True
    xcom = result.xcom_value
    assert xcom == {"taskId": TASK, "state": "succeeded", "decision": "ready_for_review"}
    assert "payload" not in json.dumps(xcom)
    assert (calls[0].method, str(calls[0].url)) == ("GET", f"https://gikyapi.com/v1/tasks/{TASK}")


@pytest.mark.parametrize("state", ["queued", "submitting", "running"])
def test_sensor_waits_for_pending_job(monkeypatch, state):
    mock_http(monkeypatch, 200, {"id": TASK, "status": state})
    assert build_sensor().poke({}) is False


@pytest.mark.parametrize("state,error", [("needs_review","manual task check"),("failed","media task failed")])
def test_sensor_blocks_terminal_failure(monkeypatch, state, error):
    mock_http(monkeypatch, 200, {"id": TASK, "status": state})
    with pytest.raises(AirflowFailException, match=error):
        build_sensor().poke({})


def test_rate_limit_surfaces_without_retry(monkeypatch):
    calls = mock_http(monkeypatch, 429, {"detail": "private synthetic detail"})
    with pytest.raises(AirflowFailException, match="^Giky API rate limit reached$"):
        build_sensor().poke({})
    assert len(calls) == 1


def test_id_validation_and_mismatch(monkeypatch):
    calls = mock_http(monkeypatch, 200, {"id": "00000000-0000-0000-0000-000000000000", "status": "succeeded"})
    with pytest.raises(AirflowFailException, match="valid Giky task UUID"):
        GikyApiHook().get_status("not-a-task-id")
    assert len(calls) == 0
    with pytest.raises(AirflowFailException, match="different task UUID"):
        build_sensor().poke({})
