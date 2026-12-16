from dataclasses import dataclass
from typing import Any, Literal

import httpx

RUNNER_TIMEOUT_SECONDS = 10

RunnerState = Literal["queued", "running", "finished", "failed", "cancelled", "unknown"]


@dataclass(frozen=True)
class RunnerStatus:
    state: RunnerState
    error: str | None


class RunnerRejected(Exception):
    pass


class RunnerUnavailable(Exception):
    def __init__(self, message: str, detail: str | None = None) -> None:
        super().__init__(message)
        self.detail = detail or message


def make_client(base_url: str) -> httpx.AsyncClient:
    # The runner's uvicorn closes idle connections after 5 s; dropping them first avoids reusing one as it closes.
    return httpx.AsyncClient(base_url=base_url, timeout=RUNNER_TIMEOUT_SECONDS, limits=httpx.Limits(keepalive_expiry=3))


async def _request(client: httpx.AsyncClient, method: str, path: str, **kwargs: Any) -> httpx.Response:
    try:
        return await client.request(method, path, **kwargs)
    except httpx.TimeoutException as e:
        raise RunnerUnavailable("The runner timed out.", f"{method} {path}: {type(e).__name__}: {e}") from e
    except httpx.ConnectError as e:
        raise RunnerUnavailable("Couldn't reach the runner. It may be stopped or restarting.", f"{method} {path}: {type(e).__name__}: {e}") from e
    except httpx.HTTPError as e:
        raise RunnerUnavailable("The connection to the runner dropped.", f"{method} {path}: {type(e).__name__}: {e}") from e


def _error_text(response: httpx.Response) -> str:
    try:
        body = response.json()
    except ValueError:
        return response.text
    return str(body["error"]) if isinstance(body, dict) and "error" in body else response.text


async def health(client: httpx.AsyncClient) -> bool:
    response = await _request(client, "GET", "/health")
    if response.status_code != 200:
        return False
    try:
        body = response.json()
    except ValueError:
        return False
    return isinstance(body, dict) and body.get("status") == "ok"


async def presets(client: httpx.AsyncClient) -> bytes:
    response = await _request(client, "GET", "/presets")
    if response.status_code != 200:
        raise RunnerUnavailable("The runner couldn't list its presets.", f"runner answered {response.status_code} to /presets")
    return response.content


async def start(client: httpx.AsyncClient, run_id: str, preset: str, overrides: dict[str, Any]) -> RunnerStatus:
    response = await _request(client, "POST", "/runs", json={"run_id": run_id, "preset": preset, "overrides": overrides})
    if response.status_code == 202:
        return RunnerStatus(state=response.json()["state"], error=None)
    if response.status_code == 422:
        raise RunnerRejected(_error_text(response))
    reason = _error_text(response).strip()
    raise RunnerUnavailable("The runner couldn't start the run.", f"runner answered {response.status_code} to the start: {reason}")


async def status(client: httpx.AsyncClient, run_id: str) -> RunnerStatus:
    response = await _request(client, "GET", f"/runs/{run_id}")
    if response.status_code == 404:
        return RunnerStatus(state="unknown", error=None)
    if response.status_code != 200:
        raise RunnerUnavailable(f"runner answered {response.status_code} to the status poll")
    body = response.json()
    return RunnerStatus(state=body["state"], error=body.get("error"))


async def cancel(client: httpx.AsyncClient, run_id: str) -> RunnerStatus:
    response = await _request(client, "POST", f"/runs/{run_id}/cancel")
    if response.status_code == 404:
        return RunnerStatus(state="unknown", error=None)
    if not response.is_success:
        raise RunnerUnavailable(f"runner answered {response.status_code} to the cancel: {_error_text(response)}")
    try:
        body = response.json()
        return RunnerStatus(state=body["state"], error=body.get("error"))
    except (ValueError, KeyError, TypeError, AttributeError) as e:
        raise RunnerUnavailable(f"runner gave an unreadable answer to the cancel: {response.text[:200]}") from e
