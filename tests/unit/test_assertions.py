import pytest

from dq_framework.core.assertions import parse_assertion


@pytest.mark.parametrize(
    ("text", "passing", "failing"),
    [
        (">= 0.95", 0.95, 0.94),
        ("> 0", 1, 0),
        ("<= 100", 100, 101),
        ("< 5", 4.9, 5),
        ("== 0", 0, 1),
        ("= 1.0", 1.0, 0.99),
        ("!= 0", 3, 0),
        ("between 0 and 1", 0.5, 1.01),
        ("BETWEEN -5 AND 5", -5, -5.1),
        (">= 1e3", 1000, 999),
    ],
)
def test_assertion_passes_and_fails_as_expected(text, passing, failing):
    assertion = parse_assertion(text)

    assert assertion(passing) is True
    assert assertion(failing) is False


def test_between_includes_both_bounds():
    assertion = parse_assertion("between 10 and 20")

    assert assertion(10) and assertion(20)


def test_single_equals_is_treated_as_double_equals():
    assert parse_assertion("= 0").operator == "=="


def test_whitespace_is_flexible():
    assertion = parse_assertion("  >=0.9 ")

    assert assertion.text == ">=0.9"
    assert assertion.bounds == (0.9,)


@pytest.mark.parametrize("text", ["", "0.95", ">= ", "=> 1", ">= abc", "between 1", "x > 1"])
def test_unparseable_assertion_explains_valid_syntax(text):
    with pytest.raises(ValueError, match="use a form like '>= 0.95'"):
        parse_assertion(text)


def test_between_with_reversed_bounds_is_rejected():
    with pytest.raises(ValueError, match="lower bound must not exceed the upper bound"):
        parse_assertion("between 5 and 1")
