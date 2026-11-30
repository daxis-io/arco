"""Tests for `arco-flow run --wait` terminal-state handling."""

from __future__ import annotations

from typing import Any

import pytest

from arco_flow.cli.commands import run as run_command
from arco_flow.cli.config import ArcoFlowConfig
from arco_flow.client import ApiResponse


class _StateClient:
    def __init__(self, states: list[str]) -> None:
        self._states = states

    def __enter__(self) -> _StateClient:
        return self

    def __exit__(self, *args: object) -> None:
        return

    def get_run(self, **kwargs: Any) -> ApiResponse:
        _ = kwargs
        return ApiResponse(payload={"state": self._states.pop(0)})


def _wait(monkeypatch: pytest.MonkeyPatch, states: list[str]) -> None:
    monkeypatch.setattr(run_command, "ArcoFlowApiClient", lambda _config: _StateClient(states))
    monkeypatch.setattr(run_command.time, "sleep", lambda _seconds: None)
    run_command._wait_for_completion(
        config=ArcoFlowConfig(workspace_id="workspace-b"), run_id="run-1", timeout=60
    )


def test_wait_returns_when_the_run_succeeds(monkeypatch: pytest.MonkeyPatch) -> None:
    _wait(monkeypatch, ["RUNNING", "SUCCEEDED"])


@pytest.mark.parametrize("state", ["FAILED", "CANCELLED", "TIMED_OUT"])
def test_wait_exits_non_zero_when_the_run_does_not_succeed(
    monkeypatch: pytest.MonkeyPatch, state: str
) -> None:
    with pytest.raises(SystemExit) as excinfo:
        _wait(monkeypatch, ["RUNNING", state])
    assert excinfo.value.code == 1
