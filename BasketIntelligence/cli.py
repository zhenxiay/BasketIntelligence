"""Command-line interface for BasketIntelligence."""

from pathlib import Path
from typing import Optional

import typer

from BasketIntelligence.create_season import CreateSeason

app = typer.Typer(help="Explore NBA season statistics.")


@app.callback()
def main() -> None:
    """BasketIntelligence commands."""


@app.command("team-shooting")
def team_shooting(
    year: str = typer.Option(..., help="NBA season end year (for example, 2025)."),
    output: Optional[Path] = typer.Option(None, help="Write CSV to this path instead of stdout."),
) -> None:
    """Fetch team shooting statistics for an NBA season as CSV."""
    try:
        data = CreateSeason(year).read_team_shooting()
    except Exception as exc:
        typer.echo(f"Unable to read team shooting statistics: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    csv = data.to_csv(index=False, lineterminator="\n")
    if output is None:
        typer.echo(csv, nl=False)
    else:
        try:
            with output.open("w", encoding="utf-8", newline="") as csv_file:
                csv_file.write(csv)
        except OSError as exc:
            typer.echo(f"Unable to write CSV to {output}: {exc}", err=True)
            raise typer.Exit(code=1) from exc


if __name__ == "__main__":
    app()
