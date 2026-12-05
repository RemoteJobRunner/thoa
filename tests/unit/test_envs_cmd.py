from unittest.mock import MagicMock, patch

from rich.console import Console
from typer.testing import CliRunner

from thoa.cli import app

runner = CliRunner()

DIGEST = "sha256:" + "c" * 64
IMAGE_ENV = {
    "public_id": "11111111-1111-1111-1111-111111111111",
    "env_type": "oci_image",
    "env_status": "validated",
    "security_status": "pending",
    "created_at": "2026-12-01T10:00:00",
    "updated_at": "2026-12-01T10:01:00",
    "env_string": f"docker.io/library/ubuntu:22.04@{DIGEST}",
    "image_reference": f"thoa2registry.azurecr.io/env/abc@{DIGEST}",
}
CONDA_ENV = {
    "public_id": "22222222-2222-2222-2222-222222222222",
    "env_type": "conda",
    "env_status": "validated",
    "created_at": "2026-11-30T10:00:00",
    "env_string": "name: env\ndependencies:\n- bwa\n- samtools\n",
}


def _invoke(args, response):
    mock_api = MagicMock()
    mock_api.get.return_value = response
    # Wide enough that Rich doesn't wrap the image reference.
    with patch("thoa.cli.commands.envs.api_client", mock_api), \
         patch("thoa.cli.commands.envs.console", Console(width=250)):
        return runner.invoke(app, ["envs", *args])


def test_show_an_image_environment_shows_its_image_digest_and_thoa_copy():
    result = _invoke(["show", IMAGE_ENV["public_id"]], [IMAGE_ENV])

    assert result.exit_code == 0, result.output
    assert "docker.io/library/ubuntu:22.04" in result.output
    assert DIGEST in result.output
    assert "thoa2registry.azurecr.io/env/abc@" in result.output
    assert "YAML" not in result.output


def test_show_an_image_not_imported_yet():
    result = _invoke(["show", IMAGE_ENV["public_id"]], [{**IMAGE_ENV, "image_reference": None}])

    assert "not imported yet" in result.output


def test_list_shows_the_image_of_an_image_environment():
    result = _invoke(["list"], [IMAGE_ENV, CONDA_ENV])

    assert result.exit_code == 0, result.output
    assert "docker.io/library/ubuntu:22.04" in result.output
    assert "bwa" in result.output
