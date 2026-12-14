import pytest

from dq_framework.core.filters import combine_filters, filter_to_sql


def test_no_filter_renders_as_none():
    assert filter_to_sql(None) is None


def test_string_filter_is_used_as_is():
    sql = "region IN ('US', 'CA') OR (region = 'EU' AND country NOT IN ('UK'))"

    assert filter_to_sql(sql) == sql


def test_surrounding_whitespace_is_trimmed():
    assert filter_to_sql("  dt = '2026-12-05'\n") == "dt = '2026-12-05'"


def test_list_is_combined_with_and_and_each_item_is_parenthesised():
    sql = filter_to_sql(["dt = '2026-12-05'", "region = 'US' OR region = 'CA'"])

    assert sql == "(dt = '2026-12-05') AND (region = 'US' OR region = 'CA')"


def test_single_item_list_needs_no_parentheses():
    assert filter_to_sql(["dt = '2026-12-05'"]) == "dt = '2026-12-05'"


def test_any_group_is_combined_with_or():
    sql = filter_to_sql({"any": ["channel = 'online'", "is_registered = true"]})

    assert sql == "(channel = 'online') OR (is_registered = true)"


def test_all_group_is_combined_with_and():
    sql = filter_to_sql({"all": ["region = 'EU'", "country NOT IN ('UK', 'CH')"]})

    assert sql == "(region = 'EU') AND (country NOT IN ('UK', 'CH'))"


def test_groups_can_be_nested_inside_lists():
    spec = [
        "dt = '2026-12-05'",
        {"any": ["region IN ('US', 'CA')", {"all": ["region = 'EU'", "vat IS NOT NULL"]}]},
    ]

    assert filter_to_sql(spec) == (
        "(dt = '2026-12-05') AND "
        "((region IN ('US', 'CA')) OR ((region = 'EU') AND (vat IS NOT NULL)))"
    )


@pytest.mark.parametrize(
    ("spec", "message"),
    [
        ("   ", "must not be empty"),
        ([], "a filter list must not be empty"),
        ({"any": []}, "'any' must not be empty"),
        ({"any": "region = 'US'"}, "'any' must be a list"),
        ({"or": ["a = 1"]}, "exactly one key: 'any' or 'all'"),
        ({"any": ["a = 1"], "all": ["b = 2"]}, "exactly one key: 'any' or 'all'"),
        (42, "got int"),
        (["a = 1", 42], "got int"),
    ],
)
def test_malformed_filters_are_rejected(spec, message):
    with pytest.raises(ValueError, match=message):
        filter_to_sql(spec)


def test_combine_filters_ands_the_parts_together():
    combined = combine_filters("dt = '2026-12-05'", "region = 'US' OR region = 'CA'")

    assert combined == "(dt = '2026-12-05') AND (region = 'US' OR region = 'CA')"


def test_combine_filters_skips_missing_parts():
    assert combine_filters(None, "a = 1", None) == "a = 1"
    assert combine_filters(None, None) is None
