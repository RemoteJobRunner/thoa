import typer
import time
from thoa.core.job_utils import list_jobs, current_job_status, find_job, print_job_detail, cancelled_message
from thoa.core.job_status import JobStatus, TERMINAL_STATUSES
from thoa.core.api_utils import api_client, StreamOutcome
from thoa.core.reconnect import JobReconnector
from rich.console import Console
from rich.panel import Panel

console = Console()

app = typer.Typer(help="Job-related commands", context_settings={"help_option_names": ["-h", "--help"]})


@app.command("list")
def list_(
    n: int = typer.Option(None, "--number", "-n", help="Number of jobs to display."),
    sort_by: str = typer.Option("started", "--sort-by", "-s", help="Sort by: started or status"),
    ascending: bool = typer.Option(False, "--asc", help="Sort ascending (default is descending)."),
):
    """List recent jobs."""

    if sort_by not in {"started", "status"}:
        console.print(Panel("[yellow]sort_by must be 'started' or 'status'[/yellow]", title="Error"))
        raise typer.Exit(1)

    list_jobs(
        limit=n,
        sort_by=sort_by,
        ascending=ascending,
    )


@app.command("get")
def get(
    job_id: str = typer.Argument(..., help="Public ID of the job to inspect."),
):
    """Show full details for a job."""
    print_job_detail(job_id)


@app.command("attach")
def attach(
    job_id: str = typer.Argument(..., help="Public ID of the job to attach to."),
):
    """Attach to a running job and stream its logs."""
    # The job runs on the backend regardless; ride out dropped connections.
    api_client.reconnector = JobReconnector(job_id, console)
    try:
        _attach(job_id)
    finally:
        api_client.reconnector = None


def _attach(job_id: str) -> None:
    job = find_job(job_id)
    if job is None:
        console.print(
            f"[bold red]Error:[/bold red] No job found with ID [cyan]{job_id}[/cyan]. "
            "Use [bold]thoa jobs list[/bold] to see your jobs."
        )
        raise typer.Exit(code=1)
    status = job.get("status", "unknown")

    if status in TERMINAL_STATUSES:
        console.print(f"Job [cyan]{job_id}[/cyan] already [bold]{status}[/bold].")
        if job.get("cancellation_reason"):
            console.print(f"[bold red]{job['cancellation_reason']}[/bold red]")
        return

    if status != JobStatus.RUNNING:
        with api_client.reconnector.status(f"Waiting for job to start running (current: {status})"):
            while status not in TERMINAL_STATUSES and status != JobStatus.RUNNING:
                time.sleep(4)
                status = current_job_status(job_id)

        if status in TERMINAL_STATUSES:
            console.print(f"Job [cyan]{job_id}[/cyan] ended with status [bold]{status}[/bold].")
            if status == JobStatus.CANCELLED and (reason := (find_job(job_id) or {}).get("cancellation_reason")):
                console.print(f"[bold red]{reason}[/bold red]")
            return

    outcome = api_client.stream_logs_blocking(job_id, from_id="0-0")

    if outcome == StreamOutcome.CANCELLED:
        console.print(f"[bold red]{cancelled_message(find_job(job_id))}[/bold red]")
    if outcome == StreamOutcome.UNAVAILABLE:
        raise typer.Exit(code=1)


@app.command("cancel")
def cancel(
    job_id: str = typer.Argument(..., help="Public ID of the job to cancel."),
):
    """Cancel a running or in-progress job."""
    response = api_client.post(f"/jobs/{job_id}/cancel")

    if response and response.get("status") == "cancelled":
        console.print(f"Job [cyan]{job_id}[/cyan] [bold red]cancelled[/bold red].")
    elif response is None:
        pass
    else:
        console.print(f"[red]Failed to cancel job:[/red] {response}")
