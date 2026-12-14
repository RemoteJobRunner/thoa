"""A job Thoa cancelled ends `thoa run` and `thoa jobs attach` with Thoa's reason, not as a
failed attempt."""
from itertools import count
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from thoa.cli import app
from thoa.core.api_utils import StreamOutcome
from thoa.core.local_transfer import PreparedTransfer

LOCAL_IMPORT = PreparedTransfer(
    transfer_id="transfer-001",
    manifest={"items": [{"provider": "local", "upload_required": True, "size": 5}]},
)
REASON = "This job was cancelled. If you think this is a mistake, contact support."

runner = CliRunner()


def _fake_api(state):
    """The backend as `thoa run` sees it; state["job"] is the job row it returns."""
    fake_job = {"public_id": "job-001"}
    fake_attempt = {"public_id": "attempt-001", "attempt_number": 1, "status": "running"}

    def api_post(path, **kwargs):
        return {
            "/scripts": {"public_id": "script-001"},
            "/jobs": fake_job,
            "/environments": {"public_id": "env-001"},
        }.get(path, {})

    def api_get(path, **kwargs):
        if path == "/users/validate_job_request":
            return {"valid": True}
        if path.startswith("/jobs?public_id="):
            return [{"public_id": "job-001", **state["job"]}]
        if path.endswith("/attempts"):
            return [fake_attempt]
        if path == "/attempts/attempt-001":
            return {**fake_attempt, "status": state["job"]["status"]}
        return {}

    mock_api = MagicMock()
    mock_api.post.side_effect = api_post
    mock_api.put.side_effect = lambda path, **kw: fake_job
    mock_api.get.side_effect = api_get
    return mock_api


def _run(tmp_path, mock_api):
    input_file = tmp_path / "data.txt"
    input_file.write_text("hello")

    mock_time = MagicMock()
    mock_time.time.side_effect = count(0.0, 5.0)
    sleeps = count()

    def bounded_sleep(_):
        if next(sleeps) > 200:
            raise AssertionError("thoa run kept waiting on a cancelled job")

    mock_time.sleep.side_effect = bounded_sleep

    with patch("thoa.cli.commands.run.api_client", mock_api), \
         patch("thoa.core.job_utils.api_client", mock_api), \
         patch("thoa.cli.commands.run.prepare_mixed_transfer", return_value=LOCAL_IMPORT), \
         patch("thoa.cli.commands.run.start_transfer"), \
         patch("thoa.cli.commands.run.upload_local_items"), \
         patch("thoa.cli.commands.run.track_transfer"), \
         patch("thoa.cli.commands.run.ClientHeartbeat"), \
         patch("thoa.cli.commands.run.time", mock_time), \
         patch("thoa.core.resolve_environment_spec", return_value=""):
        result = runner.invoke(app, ["run", "--input", str(input_file), "--tools", "bash", "--cmd", "echo hello"])
    return result, " ".join(result.output.split())


def _assert_ended_on_the_reason(result, output, expected=REASON):
    assert expected in output, result.output
    assert "Attempt 1 failed" not in output
    assert "No further attempts" not in output
    assert result.exit_code == 1


def test_a_job_cancelled_before_it_ran_ends_the_run_with_the_reason(tmp_path):
    mock_api = _fake_api({"job": {"status": "cancelled", "cancellation_reason": REASON}})

    result, output = _run(tmp_path, mock_api)

    _assert_ended_on_the_reason(result, output)
    assert mock_api.stream_logs_blocking.call_count == 0


def test_a_job_cancelled_while_running_ends_the_run_with_the_reason(tmp_path):
    state = {"job": {"status": "running", "cancellation_reason": None}}
    mock_api = _fake_api(state)

    def cancelled_mid_stream(*args, **kwargs):
        state["job"] = {"status": "cancelled", "cancellation_reason": REASON}
        return StreamOutcome.CANCELLED

    mock_api.stream_logs_blocking.side_effect = cancelled_mid_stream

    result, output = _run(tmp_path, mock_api)

    _assert_ended_on_the_reason(result, output)


def test_a_cancel_without_a_reason_says_so_as_before(tmp_path):
    """A user's own cancel, or a backend that predates the reason."""
    mock_api = _fake_api({"job": {"status": "cancelled"}})

    result, output = _run(tmp_path, mock_api)

    _assert_ended_on_the_reason(result, output, expected="Job was cancelled.")


@pytest.mark.parametrize("already_cancelled", [True, False])
def test_attach_shows_the_reason(already_cancelled):
    state = {"job": {"status": "cancelled" if already_cancelled else "running", "cancellation_reason": REASON}}
    mock_api = _fake_api(state)

    def cancelled_mid_stream(*args, **kwargs):
        state["job"] = {"status": "cancelled", "cancellation_reason": REASON}
        return StreamOutcome.CANCELLED

    mock_api.stream_logs_blocking.side_effect = cancelled_mid_stream

    with patch("thoa.cli.commands.jobs.api_client", mock_api), \
         patch("thoa.core.job_utils.api_client", mock_api), \
         patch("thoa.cli.commands.jobs.JobReconnector"):
        result = runner.invoke(app, ["jobs", "attach", "job-001"])

    assert REASON in " ".join(result.output.split()), result.output
    assert mock_api.stream_logs_blocking.call_count == (0 if already_cancelled else 1)
