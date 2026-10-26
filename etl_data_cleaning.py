"""Shared normalization and validation helpers for the ETL pipelines."""

from collections.abc import Callable, Mapping, Sequence
from math import isfinite
from typing import Any

import pandas as pd
from pandas.api.types import is_object_dtype, is_string_dtype


NULL_MARKERS = {"", "null", "none", "n/a", "na", "nan"}
EMAIL_PATTERN = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"


def _normalize_text(value: Any) -> Any:
    if not isinstance(value, str):
        return value

    normalized = value.strip()
    if normalized.casefold() in NULL_MARKERS:
        return pd.NA
    return normalized


def clean_dataframe(
    dataframe: pd.DataFrame,
    *,
    table_name: str,
    required_columns: Sequence[str],
    key_columns: Sequence[str],
    numeric_rules: Mapping[str, Mapping[str, Any]] | None = None,
    date_columns: Sequence[str] = (),
    email_columns: Sequence[str] = (),
    foreign_keys: Mapping[str, set[Any]] | None = None,
    row_validations: Mapping[str, Callable[[pd.DataFrame], pd.Series]] | None = None,
) -> pd.DataFrame:
    """Normalize a DataFrame, drop invalid rows, and report every drop category."""
    if dataframe.empty:
        raise ValueError(f"{table_name}: source returned no records")

    result = dataframe.copy()
    for column in result.columns:
        if is_object_dtype(result[column].dtype) or is_string_dtype(result[column].dtype):
            result[column] = result[column].map(_normalize_text)

    configured_columns = (
        *required_columns,
        *key_columns,
        *(numeric_rules or {}).keys(),
        *date_columns,
        *email_columns,
        *(foreign_keys or {}).keys(),
    )
    missing_columns = sorted(set(configured_columns).difference(result.columns))
    if missing_columns:
        raise ValueError(f"{table_name}: source is missing columns: {missing_columns}")

    invalid = pd.Series(False, index=result.index, dtype=bool)
    drop_counts: dict[str, int] = {}

    def mark_invalid(reason: str, rows: pd.Series) -> None:
        nonlocal invalid
        rows = rows.fillna(False).astype(bool)
        count = int(rows.sum())
        if count:
            drop_counts[reason] = count
            invalid = invalid | rows

    for column in required_columns:
        mark_invalid(f"missing {column}", result[column].isna())

    for column, rule in (numeric_rules or {}).items():
        original = result[column]
        parsed = pd.to_numeric(original, errors="coerce")
        mark_invalid(f"invalid numeric {column}", original.notna() & parsed.isna())
        mark_invalid(
            f"non-finite {column}",
            parsed.notna() & parsed.map(lambda value: not isfinite(float(value))),
        )

        if rule.get("integer", False):
            fractional = parsed.notna() & parsed.mod(1).ne(0)
            mark_invalid(f"non-integer {column}", fractional)

        minimum = rule.get("min")
        if minimum is not None:
            mark_invalid(f"{column} below {minimum}", parsed.notna() & parsed.lt(minimum))

        maximum = rule.get("max")
        if maximum is not None:
            mark_invalid(f"{column} above {maximum}", parsed.notna() & parsed.gt(maximum))

        result[column] = parsed
        if rule.get("integer", False):
            result[column] = result[column].astype("Int64")

    for column in date_columns:
        original = result[column]
        parsed = pd.to_datetime(original, errors="coerce")
        mark_invalid(f"invalid date {column}", original.notna() & parsed.isna())
        result[column] = parsed

    for column in email_columns:
        result[column] = result[column].map(
            lambda value: value.lower() if isinstance(value, str) else value
        )
        valid_email = result[column].astype("string").str.fullmatch(EMAIL_PATTERN, na=False)
        mark_invalid(f"invalid email {column}", result[column].notna() & ~valid_email)

    for column, valid_values in (foreign_keys or {}).items():
        mark_invalid(
            f"unmatched {column}",
            result[column].notna() & ~result[column].isin(valid_values),
        )

    for reason, validator in (row_validations or {}).items():
        mark_invalid(reason, ~validator(result))

    rows_to_drop = invalid
    dropped_invalid = int(rows_to_drop.sum())
    result = result.loc[~rows_to_drop].copy()

    exact_duplicates = result.duplicated(keep="first")
    dropped_exact_duplicates = int(exact_duplicates.sum())
    if dropped_exact_duplicates:
        drop_counts["exact duplicate row"] = dropped_exact_duplicates
        result = result.loc[~exact_duplicates].copy()

    conflicting_keys = result.duplicated(subset=list(key_columns), keep=False)
    dropped_conflicting_keys = int(conflicting_keys.sum())
    if dropped_conflicting_keys:
        drop_counts["conflicting duplicate key"] = dropped_conflicting_keys
        result = result.loc[~conflicting_keys].copy()

    if result.empty:
        details = ", ".join(f"{reason}: {count}" for reason, count in drop_counts.items())
        raise ValueError(f"{table_name}: all records were rejected ({details})")

    dropped_total = dropped_invalid + dropped_exact_duplicates + dropped_conflicting_keys
    print(
        f"[CLEAN] {table_name}: input={len(dataframe)}, "
        f"output={len(result)}, dropped={dropped_total}"
    )
    for reason, count in drop_counts.items():
        print(f"        - {reason}: {count}")

    return result.reset_index(drop=True)
