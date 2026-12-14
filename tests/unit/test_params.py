from dq_framework.core.params import substitute_params


def test_placeholders_are_replaced_in_nested_strings():
    raw = {"filters": ["dt = '${run_date}'"], "sql": {"text": "region = '${region}'"}}
    problems: list[str] = []

    result = substitute_params(raw, {"run_date": "2026-12-05", "region": "EU"}, problems)

    assert result == {"filters": ["dt = '2026-12-05'"], "sql": {"text": "region = 'EU'"}}
    assert problems == []


def test_non_string_param_values_are_converted_to_text():
    problems: list[str] = []

    result = substitute_params({"limit": "x < ${max}"}, {"max": 10}, problems)

    assert result == {"limit": "x < 10"}


def test_non_string_config_values_are_left_alone():
    problems: list[str] = []

    result = substitute_params({"version": 1, "cache": True}, {}, problems)

    assert result == {"version": 1, "cache": True}


def test_original_config_is_not_modified():
    raw = {"filters": ["dt = '${run_date}'"]}

    substitute_params(raw, {"run_date": "2026-12-05"}, [])

    assert raw == {"filters": ["dt = '${run_date}'"]}
