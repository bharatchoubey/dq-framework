"""Parse assertion text such as ">= 0.95" or "between 0 and 1" into a callable check.

Supported forms: `>= n`, `> n`, `<= n`, `< n`, `== n` (or `= n`), `!= n`,
and `between low and high` (inclusive on both ends).
"""

from __future__ import annotations

import operator
import re
from collections.abc import Callable
from dataclasses import dataclass

_NUMBER = r"[-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?"
_COMPARISON_PATTERN = re.compile(rf"^(>=|<=|==|!=|=|>|<)\s*({_NUMBER})$")
_BETWEEN_PATTERN = re.compile(rf"^between\s+({_NUMBER})\s+and\s+({_NUMBER})$", re.IGNORECASE)

_COMPARISONS: dict[str, Callable[[float, float], bool]] = {
    ">=": operator.ge,
    ">": operator.gt,
    "<=": operator.le,
    "<": operator.lt,
    "==": operator.eq,
    "!=": operator.ne,
}

_EXAMPLES = "'>= 0.95', '== 0', '< 100' or 'between 0 and 1'"


@dataclass(frozen=True)
class Assertion:
    """A parsed assertion. Call it with a metric value to get pass (True) or fail (False)."""

    text: str
    operator: str
    bounds: tuple[float, ...]

    def __call__(self, value: float) -> bool:
        if self.operator == "between":
            low, high = self.bounds
            return low <= value <= high
        return _COMPARISONS[self.operator](value, self.bounds[0])


def parse_assertion(text: str) -> Assertion:
    """Parse assertion text. Raises ValueError with an example of valid syntax if it can't."""
    cleaned = text.strip()

    comparison = _COMPARISON_PATTERN.match(cleaned)
    if comparison:
        symbol, number = comparison.groups()
        symbol = "==" if symbol == "=" else symbol
        return Assertion(text=cleaned, operator=symbol, bounds=(float(number),))

    between = _BETWEEN_PATTERN.match(cleaned)
    if between:
        low, high = float(between.group(1)), float(between.group(2))
        if low > high:
            raise ValueError(f"'{cleaned}': the lower bound must not exceed the upper bound")
        return Assertion(text=cleaned, operator="between", bounds=(low, high))

    raise ValueError(f"cannot understand assertion '{text}'; use a form like {_EXAMPLES}")
