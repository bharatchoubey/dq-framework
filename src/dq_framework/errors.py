"""Exceptions raised by dq_framework. Catch `DQError` to handle all of them."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from dq_framework.core.result import DQResult


class DQError(Exception):
    """Base class for every error raised by dq_framework."""


class ConfigError(DQError):
    """The DQ config is invalid. `problems` lists every issue found, not just the first."""

    def __init__(self, problems: list[str], source: str | None = None) -> None:
        self.problems = problems
        self.source = source
        where = f" in {source}" if source else ""
        lines = "\n".join(f"  - {problem}" for problem in problems)
        super().__init__(f"Invalid DQ config{where} ({len(problems)} problem(s)):\n{lines}")


class DeequSetupError(DQError):
    """Spark or Deequ is not set up in a way the framework can use."""


class SourceError(DQError):
    """The dataset could not be read, e.g. the table or path does not exist."""


class SinkError(DQError):
    """Results could not be written to the configured sink."""


class DataQualityFailed(DQError):
    """One or more rules at `error` level failed. The full result is in `result`."""

    def __init__(self, message: str, result: DQResult) -> None:
        self.result = result
        super().__init__(message)
