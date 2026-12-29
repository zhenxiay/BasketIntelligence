"""Offline tests for the team-shooting command."""

import re
from unittest.mock import Mock

import pandas as pd
from typer.testing import CliRunner

from BasketIntelligence import cli

runner = CliRunner()
ANSI_ESCAPE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")


def test_team_shooting_stdout(monkeypatch):
    season = Mock()
    season.read_team_shooting.return_value = pd.DataFrame(
        {"Team": ["Example"], "Season": ["2025"]}
    )
    create_season = Mock(return_value=season)
    monkeypatch.setattr(cli, "CreateSeason", create_season)

    result = runner.invoke(cli.app, ["team-shooting", "--year", "2025"])

    assert result.exit_code == 0
    assert result.stdout.replace("\r\n", "\n") == "Team,Season\nExample,2025\n"
    create_season.assert_called_once_with("2025")
    season.read_team_shooting.assert_called_once_with()


def test_team_shooting_output_file(monkeypatch, tmp_path):
    season = Mock()
    season.read_team_shooting.return_value = pd.DataFrame({"Team": ["Example"]})
    monkeypatch.setattr(cli, "CreateSeason", Mock(return_value=season))
    output = tmp_path / "shooting.csv"

    result = runner.invoke(
        cli.app, ["team-shooting", "--year", "2025", "--output", str(output)]
    )

    assert result.exit_code == 0
    assert result.stdout == ""
    assert output.read_text(encoding="utf-8") == "Team\nExample\n"


def test_team_shooting_help():
    result = runner.invoke(cli.app, ["team-shooting", "--help"])

    assert result.exit_code == 0
    output = ANSI_ESCAPE.sub("", result.stdout)
    assert "--year" in output
    assert "--output" in output


def test_team_shooting_requires_year():
    result = runner.invoke(cli.app, ["team-shooting"])

    assert result.exit_code == 2
    assert "--year" in ANSI_ESCAPE.sub("", result.output)


def test_team_shooting_create_error(monkeypatch):
    create_season = Mock(side_effect=RuntimeError("invalid season"))
    monkeypatch.setattr(cli, "CreateSeason", create_season)

    result = runner.invoke(cli.app, ["team-shooting", "--year", "2025"])

    assert result.exit_code == 1
    assert "invalid season" in result.output
    assert "Traceback" not in result.output
    create_season.assert_called_once_with("2025")


def test_team_shooting_fetch_error(monkeypatch):
    season = Mock()
    season.read_team_shooting.side_effect = RuntimeError("source unavailable")
    monkeypatch.setattr(cli, "CreateSeason", Mock(return_value=season))

    result = runner.invoke(cli.app, ["team-shooting", "--year", "2025"])

    assert result.exit_code == 1
    assert "source unavailable" in result.output
    assert "Traceback" not in result.output


def test_team_shooting_write_error(monkeypatch, tmp_path):
    season = Mock()
    season.read_team_shooting.return_value = pd.DataFrame({"Team": ["Example"]})
    monkeypatch.setattr(cli, "CreateSeason", Mock(return_value=season))

    result = runner.invoke(
        cli.app, ["team-shooting", "--year", "2025", "--output", str(tmp_path)]
    )

    assert result.exit_code == 1
    assert "Unable to write CSV" in result.output
