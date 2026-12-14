"""Typed access to one section of a raw config dict, collecting problems instead of raising."""

from __future__ import annotations

import difflib
from collections.abc import Mapping
from typing import Any

from dq_framework.core.assertions import parse_assertion
from dq_framework.core.filters import filter_to_sql
from dq_framework.core.models import FilterSpec


def join_path(path: str, key: str) -> str:
    return f"{path}.{key}" if path else key


class ConfigFields:
    """Reads values from one config section such as `dataset` or `checks[0]`.

    Every problem is appended to the shared `problems` list together with its full
    location (e.g. `checks[0].level`), so all of them can be reported at once.
    """

    def __init__(self, raw: Mapping[str, Any], path: str, problems: list[str]) -> None:
        self.raw = raw
        self.path = path
        self.problems = problems

    def problem(self, key: str, message: str) -> None:
        self.problems.append(f"{join_path(self.path, key)}: {message}")

    def required_str(self, key: str) -> str:
        if self.raw.get(key) in (None, ""):
            self.problem(key, "is required")
            return ""
        return self.optional_str(key) or ""

    def optional_str(self, key: str) -> str | None:
        value = self.raw.get(key)
        if value is None or isinstance(value, str):
            return value
        self.problem(key, f"must be a string, got {type(value).__name__} (try quoting it)")
        return None

    def choice(self, key: str, allowed: tuple[Any, ...], default: Any = None) -> Any:
        value = self.raw.get(key, default)
        if value in allowed:
            return value
        options = ", ".join(allowed)
        if value is None:
            self.problem(key, f"is required (one of: {options})")
        else:
            self.problem(key, f"must be one of: {options}; got {value!r}")
        return allowed[0]

    def filter(self, key: str) -> FilterSpec | None:
        value = self.raw.get(key)
        try:
            filter_to_sql(value)
        except ValueError as exc:
            self.problem(key, str(exc))
            return None
        return value

    def assertion(self, key: str, *, required: bool = False) -> str | None:
        text = self.required_str(key) if required else self.optional_str(key)
        if not text:
            return text
        try:
            parse_assertion(text)
        except ValueError as exc:
            self.problem(key, str(exc))
        return text

    def string_map(self, key: str) -> dict[str, str]:
        value = self.raw.get(key)
        if value is None:
            return {}
        if not isinstance(value, Mapping):
            self.problem(key, "must be a mapping of names to values")
            return {}
        return {str(name): str(item) for name, item in value.items()}

    def section(self, key: str, *, required: bool = False) -> ConfigFields | None:
        value = self.raw.get(key)
        if value is None:
            if required:
                self.problem(key, "is required")
            return None
        if not isinstance(value, Mapping):
            self.problem(key, "must be a mapping")
            return None
        return ConfigFields(value, join_path(self.path, key), self.problems)

    def sections(self, key: str) -> list[ConfigFields]:
        value = self.raw.get(key)
        if value is None:
            return []
        if not isinstance(value, list):
            self.problem(key, "must be a list")
            return []
        result = []
        for index, item in enumerate(value):
            path = f"{join_path(self.path, key)}[{index}]"
            if isinstance(item, Mapping):
                result.append(ConfigFields(item, path, self.problems))
            else:
                self.problems.append(f"{path}: must be a mapping")
        return result

    def unknown_keys(self, known: set[str]) -> dict[str, Any]:
        return {key: value for key, value in self.raw.items() if key not in known}

    def reject_unknown(self, known: set[str]) -> None:
        for key in self.unknown_keys(known):
            close = difflib.get_close_matches(str(key), sorted(known), n=1)
            hint = f" (did you mean '{close[0]}'?)" if close else ""
            self.problem(str(key), f"is not a recognised setting{hint}")
