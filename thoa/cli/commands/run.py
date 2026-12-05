import typer
from typing import Optional, List
import pathlib
from thoa.core.api_utils import api_client, StreamOutcome

from rich.table import Table
from rich.panel import Panel
from rich.console import Console
from rich.theme import Theme
from rich import print as rprint, get_console
from rich.spinner import Spinner
from thoa.core import resolve_environment_spec
from concurrent.futures import ThreadPoolExecutor
from threading import Thread
from thoa.config import settings

import concurrent.futures
from azure.storage.blob import BlobClient

import time
import hashlib
import mmap
from pathlib import Path
import os

from thoa.core.job_utils import (
    print_config,
    validate_user_command,
    collect_files,
    compute_md5_buffered,
    hash_all,
    file_sizes_in_bytes,
    current_job_status,
    max_threads,
    console
)
from thoa.core.input_specs import THOA_ID_KINDS, InputSpecError, parse_input_spec, resolve_thoa_ids
from thoa.core.remote_inputs import (
    authorize_google_drive_transfer,
    detect_input_source_kind,
    detect_remote_ref_kind,
    extract_google_drive_folder_id,
    track_transfer_progress,
    PUBLIC_PROVIDERS,
)
from thoa.core.local_transfer import (
    ClientHeartbeat,
    check_dataset_fits_disk,
    prepare_mixed_transfer,
    start_transfer,
    track_transfer,
    upload_local_items,
)
from thoa.core.job_status import JobStatus, UPLOAD_STATUSES, TERMINAL_STATUSES, CRASHED_MESSAGE
from thoa.core.reconnect import JobReconnector

max_threads = min(32, os.cpu_count() * 2)


_GLOB_CHARS = set("*?[")


def resolve_outputs(output: Optional[List[str]], cwd: str) -> tuple[str, Optional[List[str]]]:
    """(output_directory, output_paths) for the job, from the -o values.

    - none: everything under the current directory, as before;
    - one directory, no glob: that directory, as before (its files land directly in
      --download-dir);
    - several, or any glob: declared outputs, absolute; the job collects only those, and
      the output directory is the current directory, so downloads keep their paths
      relative to it."""
    values = [os.path.abspath(os.path.join(cwd, os.path.expanduser(v))) for v in (output or [])]
    if not values:
        return cwd, None
    if len(values) == 1 and not (_GLOB_CHARS & set(values[0])):
        return values[0], None
    return cwd, values


def _existing_input_totals(specs) -> tuple[int, int]:
    """(file count, bytes) of dataset and file id inputs, for the dry-run summary.

    An upper bound: a file in two inputs is counted twice here but staged once.
    """
    n_files, n_bytes = 0, 0
    for spec in specs:
        if spec.kind == "dataset":
            rows = api_client.get("/datasets", params={
                "public_id": spec.source,
                "include_jobs_as_input": False,
                "include_jobs_as_output": False,
                "include_context": False,
                "include_adjusted_context": False,
            }) or []
            row = rows[0] if rows else {}
            n_files += row.get("number_of_files") or 0
            n_bytes += row.get("total_size") or 0
        else:
            rows = api_client.get("/files", params={"public_id": spec.source}) or []
            row = rows[0] if rows else {}
            n_files += 1 if row else 0
            n_bytes += row.get("size") or 0
    return n_files, n_bytes


def _print_env_build_failure(job_id: str) -> None:
    console.print("\n[bold red]Environment Build Failed[/bold red]")
    console.print("[red]The environment could not be validated.[/red]\n")
    try:
        # Only environment.build_logs is read below.
        detail = api_client.get(
            f"/jobs/{job_id}/detail",
            params={"include_links": False, "include_context": False},
        )
        build_logs = (detail or {}).get("environment", {}).get("build_logs")
        if build_logs:
            console.print("[bold yellow]Environment Build Logs:[/bold yellow]")
            console.print(build_logs)
    except Exception:
        pass


def _handle_validation_failure(job_public_id: str) -> bool:
    """
    Called immediately after detecting FAILED_VALIDATION.
    Waits for the job to enter RETRYING (AI is working), then waits for it to resolve.
    Returns True if the AI fixed it and the caller should continue.
    Returns False if validation permanently failed.
    """
    _print_env_build_failure(job_public_id)

    # Wait up to 20 s for the flow to set the status to RETRYING (hook fires quickly)
    with _status("Waiting for AI to analyze the environment failure..."):
        deadline = time.time() + 20
        while time.time() < deadline:
            time.sleep(3)
            if current_job_status(job_public_id) != JobStatus.FAILED_VALIDATION:
                break
        else:
            return False  # AI never picked it up

        # Now wait while the AI is actively working
        while current_job_status(job_public_id) == JobStatus.RETRYING:
            time.sleep(3)

    if current_job_status(job_public_id) == JobStatus.FAILED_VALIDATION:
        _print_env_build_failure(job_public_id)
        return False  # AI couldn't fix it

    console.print("[yellow]AI is retrying with a corrected environment...[/yellow]")

    with _status("Re-validating corrected environment..."):
        while current_job_status(job_public_id) in {
            JobStatus.VALIDATING, JobStatus.QUEUED, JobStatus.PENDING, JobStatus.CREATED,
            JobStatus.STAGING, JobStatus.PROVISIONING,
        }:
            time.sleep(4)

    if current_job_status(job_public_id) == JobStatus.FAILED_VALIDATION:
        _print_env_build_failure(job_public_id)
        return False  # second failure — give up

    return True  # validation passed, caller continues normal flow


def _print_dry_run_summary(
    n_files: int,
    total_size_bytes: int,
    dataset_source: str,
    estimate,
    validation_passed: bool,
):
    if total_size_bytes < 1024:
        size_str = f"{total_size_bytes} B"
    elif total_size_bytes < 1024 ** 2:
        size_str = f"{total_size_bytes / 1024:.1f} KB"
    elif total_size_bytes < 1024 ** 3:
        size_str = f"{total_size_bytes / 1024 ** 2:.1f} MB"
    else:
        size_str = f"{total_size_bytes / 1024 ** 3:.2f} GB"

    table = Table(show_header=False, box=None, expand=False, padding=(0, 1))

    if dataset_source == "upload":
        table.add_row("[label]Input Files[/label]", f"[value]{n_files} file(s) ({size_str})[/value]")
        table.add_row("[label]Dataset Source[/label]", "[value]New upload[/value]")
    elif dataset_source == "existing":
        table.add_row("[label]Input Dataset[/label]", f"[value]{n_files} file(s) ({size_str})[/value]")
        table.add_row("[label]Dataset Source[/label]", "[value]Existing dataset (no upload)[/value]")
    elif dataset_source == "mixed":
        table.add_row("[label]Input Files[/label]", f"[value]{n_files} file(s) ({size_str})[/value]")
        table.add_row("[label]Dataset Source[/label]", "[value]New upload + existing data[/value]")
    else:
        table.add_row("[label]Input Files[/label]", "[value]None[/value]")

    if estimate:
        table.add_row("", "")
        table.add_row("[label]Estimated cost[/label]", f"[value]{estimate['min_credits_per_hour']:.1f} credits/hr[/value]")
        table.add_row("[label]Price range[/label]",    f"[value]{estimate['min_credits_per_hour']:.1f} – {estimate['max_credits_per_hour']:.1f} credits/hr[/value]")
    elif validation_passed:
        table.add_row("[label]Cost Estimate[/label]", "[warning]Unavailable — no matching VMs found for requested specs[/warning]")

    table.add_row("", "")
    if validation_passed:
        table.add_row("[label]Validation[/label]", "[bold green]✓ Passed — job would be accepted[/bold green]")
    else:
        table.add_row("[label]Validation[/label]", "[bold red]✗ Failed — see errors above[/bold red]")

    console.print(Panel(table, title="[bold yellow]Dry Run Summary[/bold yellow]", expand=False, border_style="yellow"))
    console.print("[yellow]Dry run complete. No job was submitted.[/yellow]")


def _status(message: str):
    """Spinner that the reconnect handler can re-label while following a job."""
    reconnector = getattr(api_client, "reconnector", None)
    if isinstance(reconnector, JobReconnector):
        return reconnector.status(message)
    return console.status(message, spinner="dots12")


def _follow_job(job_public_id: str) -> None:
    api_client.reconnector = JobReconnector(job_public_id, console)


def run_cmd(*args, **kwargs):
    try:
        return _run_job(*args, **kwargs)
    finally:
        # Never leak retry-forever behavior into later commands or tests.
        api_client.reconnector = None


def _run_job(
    inputs: Optional[List[str]] = None,
    input_dataset: Optional[str] = None,
    export_to: Optional[str] = None,
    output: Optional[List[str]] = None,
    n_cores: Optional[int] = None,
    ram: Optional[int] = None,
    storage: Optional[int] = None,
    tools: Optional[List[str]] = None,
    env_source: Optional[str] = None,
    env_id: Optional[str] = None,
    image: Optional[str] = None,
    cmd: str = "",
    download_path: Optional[str] = None,
    run_async: bool = False,
    job_name: Optional[str] = None,
    job_description: Optional[str] = None,
    dry_run: bool = False,
    verbose: bool = False,
    has_input_data: bool = True,
    use_existing_input_dataset: bool = False,
    strict: bool = False,
    max_attempts: int = 3,
    disable_preflight: bool = False,
    no_cache: bool = False,
):
    
    """Run the job with the given configuration using the Bioconda-based execution environment."""

    # --input takes local paths, Google Drive URLs, public accessions and the ids
    # of datasets or files already on THOA, all with optional ::<mount_path>.
    # --input-dataset <id> is a deprecated alias for --input <id>.
    if input_dataset:
        console.print("[yellow]--input-dataset is deprecated: pass the dataset id to --input instead.[/yellow]")
        inputs = [*(inputs or []), input_dataset.strip()]
        input_dataset = None
    try:
        parsed_inputs = [parse_input_spec(raw) for raw in (inputs or [])]
    except InputSpecError as exc:
        console.print(f"[bold red]Error:[/bold red] {exc}")
        raise typer.Exit(code=1)
    local_specs = [spec for spec in parsed_inputs if spec.kind == "local"]
    remote_specs = [spec for spec in parsed_inputs if spec.kind == "google_drive"]
    # Public accessions (SRR…, PRJNA…, GCF_…) are fetched server-side.
    public_specs = [spec for spec in parsed_inputs if spec.kind in PUBLIC_PROVIDERS]
    unknown_specs = [spec for spec in parsed_inputs if spec.kind == "unknown"]

    if unknown_specs:
        console.print(
            "[bold red]Error:[/bold red] Unsupported --input value(s): "
            + ", ".join(spec.raw for spec in unknown_specs)
        )
        raise typer.Exit(code=1)

    # Dataset and file ids: the server says which is which before anything is created.
    try:
        resolve_thoa_ids(parsed_inputs)
    except InputSpecError as exc:
        console.print(f"[bold red]Error:[/bold red] {exc}")
        raise typer.Exit(code=1)
    thoa_specs = [spec for spec in parsed_inputs if spec.kind in THOA_ID_KINDS]

    export_remote_ref = None
    export_transfer_public_id = None

    if export_to:
        export_kind = detect_remote_ref_kind(export_to)
        if export_kind == "s3":
            console.print("[bold red]Error:[/bold red] S3 exports are not implemented yet.")
            raise typer.Exit(code=1)
        if export_kind != "google_drive":
            console.print("[bold red]Error:[/bold red] Unsupported --export-to value.")
            raise typer.Exit(code=1)

        export_folder_id = extract_google_drive_folder_id(export_to)
        if not export_folder_id:
            console.print("[bold red]Error:[/bold red] Invalid Google Drive folder URL for --export-to.")
            raise typer.Exit(code=1)

        export_remote_ref = {
            "provider": "google_drive",
            "folder_id": export_folder_id,
        }

    for spec in remote_specs:
        source_kind = detect_input_source_kind(spec.source)
        if source_kind == "s3":
            console.print("[bold red]Error:[/bold red] S3 inputs are not implemented yet.")
            raise typer.Exit(code=1)
        if source_kind != "google_drive":
            console.print("[bold red]Error:[/bold red] Unsupported remote --input value.")
            raise typer.Exit(code=1)

    if export_remote_ref:
        export_payload = {
            "provider": "google_drive",
            "direction": "export",
            "remote_ref": export_remote_ref,
        }

        export_transfer = api_client.post(
            "/data-transfers",
            json=export_payload,
        )
        if not export_transfer:
            raise typer.Exit(code=1)

        export_transfer_public_id = str(export_transfer["public_id"])

        if export_transfer.get("status") == "pending_auth":
            export_status = authorize_google_drive_transfer(export_transfer_public_id)
            if not export_status:
                raise typer.Exit(code=1)

            export_transfer = api_client.get(f"/data-transfers/{export_transfer_public_id}")
            if not export_transfer or export_transfer.get("status") != "authorized":
                console.print("[bold red]Error:[/bold red] Google Drive export authorization failed.")
                raise typer.Exit(code=1)

    inputs = [spec.source for spec in local_specs]  # kept for dry-run compat

    all_files = []
    if inputs:
        all_files = collect_files(inputs)
        if len(all_files) > 1000:
            console.print(
                "[bold red]Error:[/bold red] More than 1000 input files detected. "
                "This amount is currently not supported. "
                "Please consider compressing your files into an archive and try again."
            )
            raise typer.Exit(code=1)

        # Local files only: Drive and public sizes aren't known until the manifest, so
        # POST /jobs checks the full total there.
        check_dataset_fits_disk(sum(file_sizes_in_bytes(all_files).values()), storage)

    print_config(
        inputs=inputs + [f"{spec.source} ({spec.kind})" for spec in public_specs + thoa_specs],
        input_dataset=None,
        output=output,
        n_cores=n_cores,
        ram=ram,
        storage=storage,
        tools=tools,
        env_source=env_source,
        image=image,
        cmd=cmd,
        download_path=download_path,
        run_async=run_async,
        job_name=job_name,
        job_description=job_description,
        dry_run=dry_run,
        verbose=verbose,
    )

    if not (tools or env_source or env_id or image):
        console.print(
            "[yellow]No --tools, --env-source or --env-id given: using the base environment "
            "(conda-forge and bioconda channels, no packages).[/yellow]"
        )
        if disable_preflight:
            console.print(
                "[yellow]Preflight is disabled, so no packages will be added: "
                "the command runs in the bare environment.[/yellow]"
            )
        else:
            console.print("[yellow]Preflight will add the packages your command needs.[/yellow]")

    # STEP 0: Validate that the user has sufficient resources to run the job
    valid = validate_user_command(n_cores=n_cores, ram=ram, storage=storage)

    if not valid:
        if dry_run:
            _print_dry_run_summary(
                n_files=0,
                total_size_bytes=0,
                dataset_source="none",
                estimate=None,
                validation_passed=False,
            )
        # The server's reason was printed above; exit non-zero so scripts notice.
        raise typer.Exit(code=1)

    if dry_run:
        total_size_bytes = sum(file_sizes_in_bytes(all_files).values()) if all_files else 0
        n_files = len(all_files)
        existing_files, existing_bytes = _existing_input_totals(thoa_specs)
        n_files += existing_files
        total_size_bytes += existing_bytes
        if all_files and thoa_specs:
            dataset_source = "mixed"
        elif all_files:
            dataset_source = "upload"
        elif thoa_specs:
            dataset_source = "existing"
        else:
            dataset_source = "none"

        estimate = api_client.get(
            "/azure_prices/estimate",
            params={"n_cores": n_cores, "ram": ram, "limit": 10}
        )
        if public_specs:
            console.print(
                "[yellow]Public accessions are resolved when the job is submitted; "
                "their files are not included in the size below.[/yellow]"
            )

        _print_dry_run_summary(
            n_files=n_files,
            total_size_bytes=total_size_bytes,
            dataset_source=dataset_source,
            estimate=estimate,
            validation_passed=True,
        )
        raise typer.Exit(code=0)

    # STEP 1: Resolve the environment before the job exists: a dispatched job's flow waits for it while holding a queue slot
    if env_id:
        with console.status("Looking up environment", spinner="dots12"):
            env_results = api_client.get(
                "/environments",
                params={"public_id": env_id, "include_related_jobs": False},
            )
            if not env_results:
                console.print(f"[bold red]Error:[/bold red] No environment found with ID [cyan]{env_id}[/cyan]. Use [bold]thoa envs list[/bold] to see your environments.")
                raise typer.Exit(code=1)
            environment_details = env_results[0] if isinstance(env_results, list) else env_results
        console.print(f"[green]Using existing environment[/green] [cyan]{env_id}[/cyan] (status: {environment_details.get('env_status', '?')})")
    elif image:
        # The server resolves the image to its current digest and imports it as it is.
        with console.status("Resolving image", spinner="dots12"):
            environment_details = api_client.post("/environments", json={"env_type": "oci_image", "env_string": image})
        if not environment_details:
            console.print(f"[bold red]Can't use image {image}; see the server's message above.[/bold red]")
            raise typer.Exit(code=1)
        reference, _, digest = environment_details.get("env_string", "").rpartition("@")
        console.print(f"[green]Using image[/green] [cyan]{reference}[/cyan] pinned to [cyan]{digest}[/cyan]")
    else:
        with console.status("Packaging Environment", spinner="dots12"):
            tool_list = tools.split(",") if tools else []
            env_spec = resolve_environment_spec(env_source=env_source)

            environment_details = api_client.post("/environments",
                json={
                    "tools": tool_list,
                    "env_string": env_spec
                }
            )
            if not environment_details:
                console.print("[bold red]Failed to create environment. Please check your configuration.[/bold red]")
                raise typer.Exit(code=1)

    # Hash local files, authorize Drive, resolve accessions and build the manifest
    # (which creates the job's dataset) before any job exists: bad inputs, path
    # collisions and quota problems fail without leaving a job behind.
    prepared = None
    if parsed_inputs:
        prepared = prepare_mixed_transfer(parsed_inputs, cwd=os.getcwd(), use_cache=not no_cache)

    # STEP 2: Create the script and the job
    submit_console = get_console()
    with submit_console.status(f"Starting Job Submission Workflow", spinner="dots12"):

        script_response = api_client.post("/scripts", json={
            "name": f"{job_name} script" or "Untitled Script",
            "script_content": cmd,
            "description": job_description or "No description provided",
            "security_status": "pending"
        })

        if script_response is None:
            raise typer.Exit(code=1)

        current_working_directory = str(Path.cwd())
        client_home = str(Path.home())

        output_directory, output_paths = resolve_outputs(output, cwd=str(current_working_directory))
        job_response = api_client.post("/jobs", json={
            "requested_ram": ram,
            "requested_cpu": n_cores,
            "requested_disk_space": storage,
            "has_input_data": has_input_data,
            "client_home": client_home,
            "use_existing_input_dataset": use_existing_input_dataset,
            "input_transfer_public_id": prepared.transfer_id if prepared else None,
            "export_transfer_public_id": export_transfer_public_id,
            "strict": strict,
            "max_attempts": max_attempts,
            "disable_preflight": disable_preflight,
            "output_paths": output_paths,
        })

        if job_response is None:
            raise typer.Exit(code=1)

        # Always set script/cwd/output metadata so backend can build run_command
        # and mount flags even when no input files are provided.
        job_update_payload = {
            "script_public_id": script_response["public_id"],
            "environment_public_id": environment_details["public_id"],
            "current_working_directory": str(current_working_directory),
            "download_directory": str(download_path),
            "output_directory": output_directory,
        }

        updated_job_response = api_client.put(
            f"/jobs/{job_response['public_id']}",
            json=job_update_payload,
        )
        if updated_job_response is None:
            api_client.post(f"/jobs/{job_response['public_id']}/cancel", silent_status_codes={400})
            raise typer.Exit(code=1)


        # print(f"Job started successfully. View at: {job_response.get("public_id")}")
        submit_console.print(
            f"[bold green]Job started successfully. View at:[/bold green][bold cyan] {settings.THOA_UI_URL}/workbench/jobs/{job_response.get('public_id')}[/bold cyan]")

    # STEP 3: Trigger validation of the environment ASYNC
    def validate_env_background():

        """Background thread to validate the environment."""

        env_validation_result = {"env_status": "pending"}
        # Cap how long this thread keeps polling so a stuck env never holds the
        # CLI alive past --run-async return. 10 minutes is generous for any env build.
        deadline = time.time() + 600

        while env_validation_result.get("env_status") not in ("validated", "validation_failed"):
            if time.time() > deadline:
                return
            try:
                response = api_client.get(
                    f"/environments/{environment_details['public_id']}/validate"
                )
                if isinstance(response, dict):
                    env_validation_result = response
                time.sleep(4)
            except Exception:
                time.sleep(1)

    # daemon=True so --run-async return doesn't block on this poller; Python won't
    # wait for it on interpreter exit.
    validation_thread = Thread(target=validate_env_background, daemon=True)
    validation_thread.start()


    # STEP 4: Bring the inputs in. The job already holds the import's dataset and its
    # flow stages each file as soon as it lands, so nothing here waits for the import.
    # Once the inputs are in (or the server is importing the rest on its own),
    # the job keeps running on the backend without us, so _follow_job makes
    # the rest of the run ride out dropped connections instead of crashing.
    if not parsed_inputs:
        console.print("[yellow]No input files specified. Skipping input upload.[/yellow]")
        _follow_job(job_response['public_id'])

    else:
        job_public_id = job_response['public_id']
        try:
            # Server-side copies (Drive, public accessions) start at once, alongside the local uploads.
            if prepared.has_local_uploads:
                # Only this CLI can upload them; the heartbeat lets the server tell if it goes away.
                with ClientHeartbeat(prepared.transfer_id):
                    start_transfer(prepared)
                    upload_local_items(prepared)
            else:
                start_transfer(prepared)
        except BaseException:
            # The job can't run without its inputs. A failed cancel must not hide the real
            # error; without its heartbeat the server fails the job within minutes anyway.
            try:
                api_client.post(f"/jobs/{job_public_id}/cancel", silent_status_codes={400})
            except Exception:
                console.print(
                    f"[yellow]Could not cancel job {job_public_id}. "
                    f"Run [bold]thoa jobs cancel {job_public_id}[/bold] to stop it.[/yellow]"
                )
            raise

        # Local uploads are done; the import and the job carry on without us.
        _follow_job(job_public_id)

        if run_async:
            console.print(Panel(
                f"[bold green]Job submitted successfully![/bold green]\n\n"
                f"Remaining inputs import server-side; the job stages each file as it arrives.\n\n"
                f"[label]Job ID:[/label]    [value]{job_public_id}[/value]\n"
                f"[label]View:[/label]      [value]{settings.THOA_UI_URL}/workbench/jobs/{job_public_id}[/value]\n"
                f"[label]Attach:[/label]    [value]thoa jobs attach {job_public_id}[/value]\n"
                f"[label]Cancel:[/label]    [value]thoa jobs cancel {job_public_id}[/value]",
                title="[title]Job Submitted (async)[/title]",
                expand=False,
                border_style="green"
            ))
            return

        try:
            track_transfer(prepared)
        except KeyboardInterrupt:
            # Every local file is uploaded by now, so the import and the job carry on without us.
            console.print(
                "\n[yellow]Detached. The import keeps running server-side and the job stages "
                "each file as it arrives.[/yellow]\n"
                f"  Follow: [bold]thoa jobs attach {job_public_id}[/bold]\n"
                f"  Cancel: [bold]thoa jobs cancel {job_public_id}[/bold]"
            )
            return
        except typer.Exit:
            # Gave up reconnecting (typer.Exit is a RuntimeError); already explained.
            raise
        except RuntimeError as exc:
            # The backend already failed the job along with its import.
            console.print(f"[bold red]{exc}[/bold red]")
            raise typer.Exit(code=1)

    if prepared is not None:
        with _status("Waiting for your job to start"):
            while current_job_status(updated_job_response['public_id']) in UPLOAD_STATUSES:
                time.sleep(4)

        with _status(f"Validating your environment"):
            while current_job_status(updated_job_response['public_id']) == JobStatus.VALIDATING:
                time.sleep(4)

        if current_job_status(updated_job_response['public_id']) == JobStatus.FAILED_VALIDATION:
            if not _handle_validation_failure(updated_job_response['public_id']):
                raise typer.Exit(code=1)

        # STEP 8: Poll the server for disk creation and copy status
        with _status(f"Staging your files"):
            while current_job_status(updated_job_response['public_id']) == JobStatus.STAGING:
                time.sleep(4)

    if prepared is None:
        with _status(f"Queuing your job"):
            while current_job_status(updated_job_response['public_id']) in {JobStatus.CREATED, JobStatus.QUEUED}:
                time.sleep(4)

        with _status(f"Validating your environment"):
            while current_job_status(updated_job_response['public_id']) == JobStatus.VALIDATING:
                time.sleep(4)

        if current_job_status(updated_job_response['public_id']) == JobStatus.FAILED_VALIDATION:
            if not _handle_validation_failure(updated_job_response['public_id']):
                raise typer.Exit(code=1)

    if run_async:
        console.print(Panel(
            f"[bold green]Job submitted successfully![/bold green]\n\n"
            f"[label]Job ID:[/label]   [value]{job_response['public_id']}[/value]\n"
            f"[label]Status:[/label]   [value]{current_job_status(updated_job_response['public_id'])}[/value]\n"
            f"[label]View:[/label]     [value]{settings.THOA_UI_URL}/workbench/jobs/{job_response['public_id']}[/value]",
            title="[title]Job Submitted (async)[/title]",
            expand=False,
            border_style="green"
        ))
        return

    # STEP 9: Poll until the VM has been provisioned
    with _status(f"Spawning a Virtual Machine for your job"):
        while current_job_status(updated_job_response['public_id']) == JobStatus.PROVISIONING:
            time.sleep(4)

    if current_job_status(updated_job_response['public_id']) == JobStatus.FAILED_VALIDATION:
        if not _handle_validation_failure(updated_job_response['public_id']):
            raise typer.Exit(code=1)

    # STEP 11: Wait until the VM is ready to stream logs, then connect
    with _status(f"Connecting to your job VM"):
        while current_job_status(updated_job_response['public_id']) not in {
            JobStatus.RUNNING, JobStatus.COMPLETED, JobStatus.FAILED_EXECUTION,
            JobStatus.FAILED_STARTUP, JobStatus.CRASHED, JobStatus.CANCELLED, JobStatus.FAILED_VALIDATION
        }:
            time.sleep(4)

    if current_job_status(updated_job_response['public_id']) == JobStatus.FAILED_VALIDATION:
        if not _handle_validation_failure(updated_job_response['public_id']):
            raise typer.Exit(code=1)

    # STEP 11b: Stream logs for each attempt, following AI retries
    job_public_id = job_response['public_id']
    seen_attempt_numbers: set[int] = set()

    def _get_attempts() -> list[dict]:
        result = api_client.get(f"/jobs/{job_public_id}/attempts")
        return result if isinstance(result, list) else []

    def _poll_attempt_outcome(attempt_public_id: str) -> StreamOutcome:
        """Follow an attempt to its end when live logs are unavailable."""
        with _status("Following job status instead"):
            while True:
                attempt_data = api_client.get(f"/attempts/{attempt_public_id}") or {}
                status = attempt_data.get("status")
                if status in TERMINAL_STATUSES:
                    return (
                        StreamOutcome.SUCCEEDED if status == JobStatus.COMPLETED
                        else StreamOutcome.FAILED
                    )
                time.sleep(4)

    def _stream_attempt(attempt: dict) -> StreamOutcome:
        """Stream logs for one attempt."""
        n = attempt['attempt_number']
        console.print(f"\n[bold]Attempt {n}[/bold]")
        # Pass job_public_id — the gateway resolves it to the latest attempt's Redis stream
        outcome = api_client.stream_logs_blocking(job_public_id, from_id="0-0")
        if outcome == StreamOutcome.UNAVAILABLE:
            # The job runs on without us; its status is the only source of truth left.
            return _poll_attempt_outcome(attempt['public_id'])
        return outcome

    def _wait_for_attempt_running(attempt_public_id: str, timeout: int = 300) -> bool:
        """Poll until attempt is running (or terminal). Returns True if running/completed."""
        deadline = time.time() + timeout
        running_or_terminal = {
            JobStatus.RUNNING, JobStatus.COMPLETED, JobStatus.FAILED_EXECUTION,
            JobStatus.FAILED_STARTUP, JobStatus.CRASHED, JobStatus.CANCELLED, JobStatus.FAILED_VALIDATION,
        }
        while time.time() < deadline:
            attempt_data = api_client.get(f"/attempts/{attempt_public_id}")
            if attempt_data and attempt_data.get("status") in running_or_terminal:
                return True
            time.sleep(4)
        return False

    # Stream all attempts (starting from what's already running)
    final_succeeded = False
    while True:
        attempts = _get_attempts()
        # Find the next unseen attempt
        next_attempt = next(
            (a for a in attempts if a['attempt_number'] not in seen_attempt_numbers),
            None
        )
        if next_attempt is None:
            # No new attempt yet — wait briefly and check again (AI may be creating one)
            time.sleep(4)
            attempts = _get_attempts()
            next_attempt = next(
                (a for a in attempts if a['attempt_number'] not in seen_attempt_numbers),
                None
            )
            if next_attempt is None:
                break

        n = next_attempt['attempt_number']
        seen_attempt_numbers.add(n)

        if n > 1:
            # Show what the AI changed
            ai_note = next_attempt.get('ai_note') or ''
            if ai_note:
                console.print(f"\n[yellow]AI retry — Attempt {n}:[/yellow] {ai_note}")
            else:
                console.print(f"\n[yellow]AI is retrying with Attempt {n}...[/yellow]")
            with _status(f"Waiting for Attempt {n} to start"):
                _wait_for_attempt_running(next_attempt['public_id'])

        # Nothing marks the log stream done when we crash, so streaming would hang.
        if current_job_status(job_public_id) == JobStatus.CRASHED:
            console.print(f"[red]{CRASHED_MESSAGE}[/red]")
            raise typer.Exit(code=1)

        outcome = _stream_attempt(next_attempt)
        final_succeeded = outcome == StreamOutcome.SUCCEEDED

        if final_succeeded:
            break

        if current_job_status(job_public_id) == JobStatus.CRASHED:
            console.print(f"[red]{CRASHED_MESSAGE}[/red]")
            raise typer.Exit(code=1)

        # Failure — wait while AI is analyzing (job status == RETRYING), then check for new attempt
        console.print(f"\n[bold red]Attempt {n} failed.[/bold red]")
        found_next = False
        # Give the flow up to 15 s to transition the job to RETRYING
        deadline_retrying = time.time() + 15
        while time.time() < deadline_retrying:
            if current_job_status(job_public_id) == JobStatus.RETRYING:
                break
            time.sleep(3)

        if current_job_status(job_public_id) == JobStatus.RETRYING:
            with _status("AI is analyzing the failure, waiting for retry..."):
                while current_job_status(job_public_id) == JobStatus.RETRYING:
                    time.sleep(3)
            fresh_attempts = _get_attempts()
            found_next = len(fresh_attempts) > len(seen_attempt_numbers)
        if not found_next:
            # Fetch the latest attempt to surface any AI diagnosis note
            fresh_attempts = _get_attempts()
            last_attempt = fresh_attempts[-1] if fresh_attempts else None
            ai_note = (last_attempt or {}).get('ai_note') or ''
            if ai_note:
                console.print(f"\n[yellow]AI diagnosis:[/yellow] {ai_note}")
            if current_job_status(job_public_id) == JobStatus.CRASHED:
                console.print(f"[red]{CRASHED_MESSAGE}[/red]")
            else:
                console.print("[red]No further attempts. Job failed.[/red]")
            break

    if not final_succeeded:
        raise typer.Exit(code=1)

    # STEP 12: Download output files to the local machine
    with _status(f"Job Completed! Preparing your output dataset"):
        while current_job_status(updated_job_response['public_id']) == JobStatus.CLEANUP:
            time.sleep(4)
            if current_job_status(updated_job_response['public_id']) == JobStatus.COMPLETED:
                break

    if export_transfer_public_id:
        # Job is done; the backend has kicked off the export-to-Drive transfer.
        # Show per-file progress until the export terminates.
        export_final = track_transfer_progress(
            export_transfer_public_id,
            label="Exporting to Google Drive",
        )
        if export_final.get("status") == "failed":
            export_blob = api_client.get(f"/data-transfers/{export_transfer_public_id}")
            error = (export_blob or {}).get("error_message") or "unknown error"
            console.print(
                f"[bold red]Google Drive export failed:[/bold red] {error}"
            )
        else:
            console.print(
                f"[green]Exported {export_final.get('completed_items', 0)} file(s), "
                f"{export_final.get('completed_bytes', 0)} bytes "
                f"to Google Drive[/green]"
            )

    if current_job_status(updated_job_response['public_id']) == JobStatus.CANCELLED:
        console.print("[yellow]Job was cancelled. No output files will be downloaded.[/yellow]")
        raise typer.Exit(code=1)

    with _status(f"Downloading output files"):
        if download_path:
            job_with_output = api_client.get(f"/jobs?public_id={updated_job_response['public_id']}")[0]
            output_dataset_id = job_with_output.get("output_dataset_public_id")

            if not output_dataset_id:
                console.print("\n[yellow]No output dataset found — skipping download.[/yellow]")
                raise typer.Exit(code=0)

            output_links = api_client.get(
                "/temporary_links",
                params={
                    "dataset_public_id": output_dataset_id,
                    "job_public_id": updated_job_response['public_id'],
                    "link_type": "download_outputs"
                }
            )

            if not output_links:
                console.print("\n[yellow]No output files to download.[/yellow]")
                raise typer.Exit(code=0)

            for link in output_links:

                remote_output_path_parent = Path(output_directory)
                local_output_path = Path(download_path) 

                remote_link_path = Path(link.get("client_path"))
                local_link_path = Path(str(remote_link_path).replace(str(remote_output_path_parent), str(local_output_path)))

                if not local_link_path.parent.exists():
                    local_link_path.parent.mkdir(parents=True, exist_ok=True)

                try:
                    sas_url = link["url"]
                    blob = BlobClient.from_blob_url(sas_url)
                    print(f"[DOWNLOAD] {blob.blob_name} -> {local_link_path}")
                    stream = blob.download_blob(max_concurrency=4)
                    with open(local_link_path, "wb") as fh:
                        for chunk in stream.chunks():
                            fh.write(chunk)

                    # Optional: verify MD5 if uploader set it in metadata
                    try:
                        remote_md5 = (blob.get_blob_properties().metadata or {}).get("md5")
                        if remote_md5:
                            local_md5 = compute_md5_buffered(local_link_path)
                            if local_md5 != remote_md5:
                                print(f"[WARN] MD5 mismatch for {local_link_path.name}: remote={remote_md5} local={local_md5}")
                    except Exception:
                        pass
                    print(f"[SUCCESS] Downloaded {local_link_path}")
                except Exception as e:
                    print(f"[ERROR] Failed to download from {sas_url}: {e}")
                
