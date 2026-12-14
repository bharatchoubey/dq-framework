"""Replace `${name}` placeholders in a parsed config with runtime values."""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

from dq_framework.core.fields import join_path

_PARAM_PATTERN = re.compile(r"\$\{(\w+)\}")


def substitute_params(raw: Any, params: Mapping[str, Any], problems: list[str]) -> Any:
    """Return a copy of `raw` with every `${name}` in a string value replaced.

    Unknown names are left in place and reported once each, at their first location.
    """
    missing: dict[str, str] = {}

    def substitute(value: Any, path: str) -> Any:
        if isinstance(value, str):
            return _PARAM_PATTERN.sub(lambda match: lookup(match.group(1), path), value)
        if isinstance(value, Mapping):
            return {key: substitute(item, join_path(path, str(key))) for key, item in value.items()}
        if isinstance(value, list):
            return [substitute(item, f"{path}[{index}]") for index, item in enumerate(value)]
        return value

    def lookup(name: str, path: str) -> str:
        if name in params:
            return str(params[name])
        missing.setdefault(name, path)
        return f"${{{name}}}"

    result = substitute(raw, "")
    for name, path in missing.items():
        problems.append(
            f"{path}: no value for parameter ${{{name}}}; pass it with params={{'{name}': ...}}"
        )
    return result
