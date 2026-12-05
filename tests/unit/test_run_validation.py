"""
Client-side validation tests for `thoa run`.
These do NOT require a live backend - they test CLI argument validation.
"""

import pytest
from unittest.mock import patch, MagicMock
from typer.testing import CliRunner
from thoa.cli import app
from thoa.core.api_utils import StreamOutcome
from thoa.core.local_transfer import PreparedTransfer

runner = CliRunner()


def test_run_rejects_more_than_1000_files(tmp_path):
    for i in range(1001):
        (tmp_path / f"file_{i}.txt").touch()

    result = runner.invoke(app, [
        "run",
        "--input", str(tmp_path),
        "--tools", "bash",
        "--cmd", "echo hello",
    ])

    assert result.exit_code == 1
    assert "1000" in result.output


@pytest.mark.parametrize("env_args", [
    ["--tools", "bwa", "--env-id", "11111111-1111-1111-1111-111111111111"],
    ["--tools", "bwa", "--env-source", "environment.yml"],
    ["--env-source", "environment.yml", "--env-id", "11111111-1111-1111-1111-111111111111"],
    ["--image", "ubuntu:22.04", "--tools", "bwa"],
    ["--image", "ubuntu:22.04", "--env-id", "11111111-1111-1111-1111-111111111111"],
])
def test_run_rejects_more_than_one_env_option(env_args):
    mock_api = MagicMock()
    with patch("thoa.cli.commands.run.api_client", mock_api), \
         patch("thoa.core.job_utils.api_client", mock_api):
        result = runner.invoke(app, ["run", *env_args, "--cmd", "echo hello"])

    assert result.exit_code == 1
    assert "mutually exclusive" in result.output
    mock_api.post.assert_not_called()


def _run_without_env_options(extra_args):
    def api_post_side_effect(path, **kwargs):
        if path == "/scripts":
            return {"public_id": "script-base"}
        if path == "/jobs":
            return {"public_id": "job-base"}
        if path == "/environments":
            return {"public_id": "env-base"}
        return {}

    def api_get_side_effect(path, **kwargs):
        if path == "/users/validate_job_request":
            return {"valid": True}
        return {}

    mock_api = MagicMock()
    mock_api.post.side_effect = api_post_side_effect
    mock_api.put.return_value = {"public_id": "job-base"}
    mock_api.get.side_effect = api_get_side_effect

    mock_time = MagicMock()
    mock_time.time.return_value = 0.0

    with patch("thoa.cli.commands.run.api_client", mock_api), \
         patch("thoa.core.job_utils.api_client", mock_api), \
         patch("thoa.cli.commands.run.time", mock_time):
        result = runner.invoke(app, ["run", "--cmd", "echo hi", "--run-async", *extra_args])

    return result, mock_api


def test_run_without_env_options_uses_base_environment():
    result, mock_api = _run_without_env_options([])

    assert result.exit_code == 0, result.output
    assert "base environment" in result.output
    assert "Preflight will add" in result.output
    env_calls = [c for c in mock_api.post.call_args_list if c.args[0] == "/environments"]
    assert len(env_calls) == 1
    assert env_calls[0].kwargs["json"] == {"tools": [], "env_string": ""}


def test_run_without_env_options_and_disabled_preflight_says_env_is_bare():
    result, mock_api = _run_without_env_options(["--disable-preflight"])

    assert result.exit_code == 0, result.output
    assert "base environment" in result.output
    assert "bare environment" in result.output
    assert "Preflight will add" not in result.output


def test_run_with_tools_does_not_mention_base_environment():
    result, _ = _run_without_env_options(["--tools", "bash"])

    assert result.exit_code == 0, result.output
    assert "base environment" not in result.output


def test_run_input_dataset_rejects_a_non_id():
    # --input-dataset is an alias for --input, so a value that isn't an id is rejected.
    result = runner.invoke(app, [
        "run",
        "--input-dataset", "abc123",
        "--tools", "bash",
        "--cmd", "echo hello",
    ])

    assert result.exit_code != 0
    assert "abc123" in result.output


def test_run_async_exits_after_upload(tmp_path):
    input_file = tmp_path / "data.txt"
    input_file.write_text("hello")

    fake_job = {"public_id": "job-async-001"}
    fake_script = {"public_id": "script-001"}
    fake_env = {"public_id": "env-001"}
    local_import = PreparedTransfer(
        transfer_id="transfer-001",
        manifest={"items": [{"provider": "local", "upload_required": True, "size": 5}]},
    )

    def api_post_side_effect(path, **kwargs):
        if path == "/scripts":
            return fake_script
        if path == "/jobs":
            return fake_job
        if path == "/environments":
            return fake_env
        return {}

    def api_put_side_effect(path, **kwargs):
        return fake_job

    def api_get_side_effect(path, **kwargs):
        if path == "/users/validate_job_request":
            return {"valid": True}
        return {}

    mock_api = MagicMock()
    mock_api.post.side_effect = api_post_side_effect
    mock_api.put.side_effect = api_put_side_effect
    mock_api.get.side_effect = api_get_side_effect

    mock_time = MagicMock()
    mock_time.time.return_value = 0.0  # real float so deadline arithmetic works

    with patch("thoa.cli.commands.run.api_client", mock_api), \
         patch("thoa.core.job_utils.api_client", mock_api), \
         patch("thoa.cli.commands.run.prepare_mixed_transfer", return_value=local_import), \
         patch("thoa.cli.commands.run.start_transfer"), \
         patch("thoa.cli.commands.run.upload_local_items") as mock_upload, \
         patch("thoa.cli.commands.run.track_transfer") as mock_track, \
         patch("thoa.cli.commands.run.ClientHeartbeat"), \
         patch("thoa.cli.commands.run.time", mock_time), \
         patch("thoa.core.resolve_environment_spec", return_value=""):

        result = runner.invoke(app, [
            "run",
            "--input", str(input_file),
            "--tools", "bash",
            "--cmd", "echo hello",
            "--run-async",
        ])

    assert mock_api.stream_logs_blocking.call_count == 0, \
        "stream_logs_blocking should not be called with --run-async"
    # Returns once its own local files are up; the import and the job carry on server-side.
    mock_upload.assert_called_once_with(local_import)
    mock_track.assert_not_called()
    assert "job-async-001" in result.output, \
        f"Job ID should appear in output, got: {result.output}"
    assert result.exit_code == 0, \
        f"Expected exit_code 0, got {result.exit_code}. Output: {result.output}"


def test_run_async_no_inputs_exits_before_provisioning():
    fake_job = {"public_id": "job-async-002"}
    fake_script = {"public_id": "script-002"}
    fake_env = {"public_id": "env-002"}

    def api_post_side_effect(path, **kwargs):
        if path == "/scripts":
            return fake_script
        if path == "/jobs":
            return fake_job
        if path == "/environments":
            return fake_env
        return {}

    def api_put_side_effect(path, **kwargs):
        return fake_job

    def api_get_side_effect(path, **kwargs):
        if path == "/users/validate_job_request":
            return {"valid": True}
        return {}

    mock_api = MagicMock()
    mock_api.post.side_effect = api_post_side_effect
    mock_api.put.side_effect = api_put_side_effect
    mock_api.get.side_effect = api_get_side_effect

    mock_time = MagicMock()
    mock_time.time.return_value = 0.0  # real float so deadline arithmetic works

    with patch("thoa.cli.commands.run.api_client", mock_api), \
         patch("thoa.core.job_utils.api_client", mock_api), \
         patch("thoa.cli.commands.run.time", mock_time), \
         patch("thoa.core.resolve_environment_spec", return_value=""):

        result = runner.invoke(app, [
            "run",
            "--tools", "bash",
            "--cmd", "echo hello",
            "--run-async",
        ])

    assert mock_api.stream_logs_blocking.call_count == 0, \
        "stream_logs_blocking should not be called with --run-async"
    assert "job-async-002" in result.output, \
        f"Job ID should appear in output, got: {result.output}"
    assert result.exit_code == 0, \
        f"Expected exit_code 0, got {result.exit_code}. Output: {result.output}"


def test_attach_completed_job_exits_with_message():
    mock_api = MagicMock()
    mock_api.get.return_value = [{"status": "completed", "name": "test-job"}]

    with patch("thoa.core.job_utils.api_client", mock_api), \
         patch("thoa.core.api_utils.api_client", mock_api):

        result = runner.invoke(app, ["jobs", "attach", "abc-123-def"])

    assert result.exit_code == 0, \
        f"Expected exit_code 0, got {result.exit_code}. Output: {result.output}"
    assert "already" in result.output.lower(), \
        f"Expected 'already' in output, got: {result.output}"
    assert "completed" in result.output.lower(), \
        f"Expected 'completed' in output, got: {result.output}"
    assert mock_api.stream_logs_blocking.call_count == 0, \
        "stream_logs_blocking should not be called for a completed job"


def test_attach_running_job_streams_logs():
    mock_api = MagicMock()
    mock_api.get.return_value = [{"status": "running", "name": "test-job"}]

    with patch("thoa.core.job_utils.api_client", mock_api), \
         patch("thoa.core.api_utils.api_client", mock_api), \
         patch("thoa.cli.commands.jobs.api_client", mock_api):

        result = runner.invoke(app, ["jobs", "attach", "abc-123-def"])

    assert result.exit_code == 0, \
        f"Expected exit_code 0, got {result.exit_code}. Output: {result.output}"
    mock_api.stream_logs_blocking.assert_called_once_with("abc-123-def", from_id="0-0")


def test_attach_provisioning_job_waits_then_streams():
    mock_api = MagicMock()
    status_sequence = [
        [{"status": "provisioning", "name": "test-job"}],
        [{"status": "provisioning", "name": "test-job"}],
        [{"status": "running", "name": "test-job"}],
    ]
    mock_api.get.side_effect = status_sequence

    mock_time = MagicMock()

    with patch("thoa.core.job_utils.api_client", mock_api), \
         patch("thoa.core.api_utils.api_client", mock_api), \
         patch("thoa.cli.commands.jobs.api_client", mock_api), \
         patch("thoa.cli.commands.jobs.time", mock_time):

        result = runner.invoke(app, ["jobs", "attach", "abc-123-def"])

    assert result.exit_code == 0, \
        f"Expected exit_code 0, got {result.exit_code}. Output: {result.output}"
    assert mock_api.stream_logs_blocking.call_count == 1, \
        "stream_logs_blocking should be called exactly once"
    assert mock_time.sleep.call_count >= 1, \
        "time.sleep should be called at least once while waiting"


def test_attach_exits_nonzero_when_stream_unavailable():
    # The stream is the whole point of attach: if it never opened, say so.
    mock_api = MagicMock()
    mock_api.get.return_value = [{"status": "running", "name": "test-job"}]
    mock_api.stream_logs_blocking.return_value = StreamOutcome.UNAVAILABLE

    with patch("thoa.core.job_utils.api_client", mock_api), \
         patch("thoa.core.api_utils.api_client", mock_api), \
         patch("thoa.cli.commands.jobs.api_client", mock_api):

        result = runner.invoke(app, ["jobs", "attach", "abc-123-def"])

    assert result.exit_code == 1, \
        f"Expected exit_code 1, got {result.exit_code}. Output: {result.output}"


def test_attach_unknown_job_exits_nonzero_without_waiting():
    # An id this account doesn't have used to poll "current: unknown" forever.
    mock_api = MagicMock()
    mock_api.get.return_value = []
    mock_time = MagicMock()

    with patch("thoa.core.job_utils.api_client", mock_api),          patch("thoa.core.api_utils.api_client", mock_api),          patch("thoa.cli.commands.jobs.api_client", mock_api),          patch("thoa.cli.commands.jobs.time", mock_time):

        result = runner.invoke(app, ["jobs", "attach", "00000000-0000-0000-0000-000000000000"])

    assert result.exit_code == 1, result.output
    assert "No job found" in result.output
    mock_time.sleep.assert_not_called()
    mock_api.stream_logs_blocking.assert_not_called()


def test_cancel_job_success():
    mock_api = MagicMock()
    mock_api.post.return_value = {"status": "cancelled", "job_id": "abc-123-def"}

    with patch("thoa.cli.commands.jobs.api_client", mock_api):
        result = runner.invoke(app, ["jobs", "cancel", "abc-123-def"])

    assert result.exit_code == 0
    assert "cancelled" in result.output.lower()
    mock_api.post.assert_called_once_with("/jobs/abc-123-def/cancel")


def test_cancel_job_already_completed():
    mock_api = MagicMock()
    mock_api.post.return_value = None

    with patch("thoa.cli.commands.jobs.api_client", mock_api):
        result = runner.invoke(app, ["jobs", "cancel", "abc-123-def"])

    assert result.exit_code == 0
    mock_api.post.assert_called_once_with("/jobs/abc-123-def/cancel")


def _mock_api_without_env():
    mock_api = MagicMock()
    mock_api.post.side_effect = lambda path, **kwargs: {"public_id": f"{path.strip('/')}-001"}
    mock_api.put.return_value = {"public_id": "jobs-001"}
    mock_api.get.side_effect = lambda path, **kwargs: (
        {"valid": True} if path == "/users/validate_job_request" else []
    )
    return mock_api


def test_run_unknown_env_id_creates_no_job():
    mock_api = _mock_api_without_env()

    with patch("thoa.cli.commands.run.api_client", mock_api), \
         patch("thoa.core.job_utils.api_client", mock_api):
        result = runner.invoke(app, [
            "run",
            "--env-id", "00000000-0000-4000-8000-000000000000",
            "--cmd", "echo zombie",
        ])

    assert result.exit_code == 1, result.output
    posted = [c.args[0] for c in mock_api.post.call_args_list]
    assert "/jobs" not in posted, f"A job was created: {posted}"


def test_run_missing_env_source_creates_no_job():
    mock_api = _mock_api_without_env()

    with patch("thoa.cli.commands.run.api_client", mock_api), \
         patch("thoa.core.job_utils.api_client", mock_api):
        result = runner.invoke(app, [
            "run",
            "--env-source", "does-not-exist.yml",
            "--cmd", "echo zombie",
        ])

    assert isinstance(result.exception, FileNotFoundError), result.output
    posted = [c.args[0] for c in mock_api.post.call_args_list]
    assert "/jobs" not in posted, f"A job was created: {posted}"


def test_run_cancels_job_when_attaching_env_fails():
    mock_api = MagicMock()
    mock_api.post.side_effect = lambda path, **kwargs: {"public_id": f"{path.strip('/')}-001"}
    mock_api.put.return_value = None
    mock_api.get.side_effect = lambda path, **kwargs: (
        {"valid": True} if path == "/users/validate_job_request" else [{"public_id": "env-001"}]
    )

    with patch("thoa.cli.commands.run.api_client", mock_api), \
         patch("thoa.core.job_utils.api_client", mock_api):
        result = runner.invoke(app, [
            "run",
            "--env-id", "env-001",
            "--cmd", "echo zombie",
        ])

    assert result.exit_code == 1, result.output
    posted = [c.args[0] for c in mock_api.post.call_args_list]
    assert "/jobs/jobs-001/cancel" in posted, f"Job was not cancelled: {posted}"


def test_no_cache_flag_is_forwarded_to_run_cmd():
    for extra, expected in (([], False), (["--no-cache"], True)):
        with patch("thoa.cli.run.run_cmd") as mock_run:
            result = runner.invoke(app, [
                "run", "--tools", "bash", "--cmd", "echo hello", *extra,
            ])
        assert result.exit_code == 0, result.output
        assert mock_run.call_args.kwargs["no_cache"] is expected


def _rejecting_api():
    # /users/validate_job_request answers 400 (the client prints it and returns None).
    mock_api = MagicMock()
    mock_api.get.return_value = None
    return mock_api


def test_run_rejected_by_resource_validation_exits_nonzero():
    mock_api = _rejecting_api()
    with patch("thoa.cli.commands.run.api_client", mock_api), \
         patch("thoa.core.job_utils.api_client", mock_api):
        result = runner.invoke(app, ["run", "--tools", "bash", "--cmd", "echo hello"])

    assert result.exit_code == 1, result.output
    mock_api.post.assert_not_called()  # no environment, script or job is created


def test_dry_run_rejected_by_resource_validation_exits_nonzero():
    mock_api = _rejecting_api()
    with patch("thoa.cli.commands.run.api_client", mock_api), \
         patch("thoa.core.job_utils.api_client", mock_api):
        result = runner.invoke(app, ["run", "--tools", "bash", "--cmd", "echo hello", "--dry-run"])

    assert result.exit_code == 1, result.output
    assert "Failed" in result.output
    # The estimate wasn't fetched, so don't blame it on missing VM sizes.
    assert "no matching VMs" not in result.output


DIGEST = "sha256:" + "c" * 64


def _run_with_image(environment_response):
    def api_post_side_effect(path, **kwargs):
        if path == "/environments":
            return environment_response
        if path == "/scripts":
            return {"public_id": "script-img"}
        if path == "/jobs":
            return {"public_id": "job-img"}
        return {}

    mock_api = MagicMock()
    mock_api.post.side_effect = api_post_side_effect
    mock_api.put.return_value = {"public_id": "job-img"}
    mock_api.get.side_effect = lambda path, **kwargs: {"valid": True} if path == "/users/validate_job_request" else {}
    mock_time = MagicMock()
    mock_time.time.return_value = 0.0

    with patch("thoa.cli.commands.run.api_client", mock_api), \
         patch("thoa.core.job_utils.api_client", mock_api), \
         patch("thoa.cli.commands.run.time", mock_time):
        result = runner.invoke(app, [
            "run", "--image", "docker://quay.io/biocontainers/samtools:1.19--h50ea8bc_0",
            "--cmd", "samtools --version", "--run-async",
        ])
    return result, mock_api


def test_run_with_an_image_creates_an_image_environment_and_shows_its_digest():
    result, mock_api = _run_with_image({
        "public_id": "env-img",
        "env_type": "oci_image",
        "env_string": f"quay.io/biocontainers/samtools:1.19--h50ea8bc_0@{DIGEST}",
    })

    assert result.exit_code == 0, result.output
    env_calls = [c for c in mock_api.post.call_args_list if c.args[0] == "/environments"]
    assert [c.kwargs["json"] for c in env_calls] == [
        {"env_type": "oci_image", "env_string": "docker://quay.io/biocontainers/samtools:1.19--h50ea8bc_0"},
    ]
    assert DIGEST in result.output
    assert "base environment" not in result.output
    attached = [c.kwargs["json"].get("environment_public_id") for c in mock_api.put.call_args_list if "json" in c.kwargs]
    assert "env-img" in attached


def test_run_with_an_image_the_server_refuses_creates_no_job():
    result, mock_api = _run_with_image(None)  # the API client already printed the server's message

    assert result.exit_code == 1, result.output
    assert "Can't use image" in result.output
    posted = [c.args[0] for c in mock_api.post.call_args_list]
    assert "/jobs" not in posted


# --------------------------------------------------------------------- --output

@pytest.mark.parametrize("values, expected", [
    (None, ("/w", None)),
    ([], ("/w", None)),
    (["results"], ("/w/results", None)),
    (["/abs/out"], ("/abs/out", None)),
    (["results", "logs/*.log"], ("/w", ["/w/results", "/w/logs/*.log"])),
    (["**/*.bam"], ("/w", ["/w/**/*.bam"])),
    (["run[12]/out"], ("/w", ["/w/run[12]/out"])),
])
def test_resolve_outputs(values, expected):
    from thoa.cli.commands.run import resolve_outputs

    assert resolve_outputs(values, cwd="/w") == expected


def _job_payloads(mock_api):
    post = next(c.kwargs["json"] for c in mock_api.post.call_args_list if c.args[0] == "/jobs")
    put = next(c.kwargs["json"] for c in mock_api.put.call_args_list if c.args[0].startswith("/jobs/"))
    return post, put


def test_several_outputs_and_globs_are_declared(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    result, mock_api = _run_without_env_options(["--tools", "bash", "-o", "results", "-o", "logs/*.log"])

    assert result.exit_code == 0, result.output
    post, put = _job_payloads(mock_api)
    assert post["output_paths"] == [str(tmp_path / "results"), str(tmp_path / "logs/*.log")]
    assert put["output_directory"] == str(tmp_path)


def test_one_output_directory_keeps_its_old_meaning(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    result, mock_api = _run_without_env_options(["--tools", "bash", "-o", "results"])

    assert result.exit_code == 0, result.output
    post, put = _job_payloads(mock_api)
    assert post["output_paths"] is None
    assert put["output_directory"] == str(tmp_path / "results")


def test_no_output_collects_the_current_directory(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    result, mock_api = _run_without_env_options(["--tools", "bash"])

    assert result.exit_code == 0, result.output
    post, put = _job_payloads(mock_api)
    assert post["output_paths"] is None
    assert put["output_directory"] == str(tmp_path)
