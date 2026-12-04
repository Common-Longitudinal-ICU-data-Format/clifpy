"""Shared test helpers for SOFA-2 subscore tests."""

import logging
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import pytest


@pytest.fixture
def clifpy_caplog(caplog):
    """caplog that still sees clifpy records after setup_logging() has run.

    Constructing any table calls setup_logging(), which sets
    logging.getLogger('clifpy').propagate = False. caplog's handler sits on the
    root logger, so once an earlier test in the session has built a table these
    records stop arriving: positive log assertions fail and negative ones pass
    without checking anything. Attach directly to the clifpy logger instead
    (same pattern as tests/utils/test_validator.py).
    """
    clifpy_logger = logging.getLogger('clifpy')
    previous = clifpy_logger.propagate
    clifpy_logger.addHandler(caplog.handler)
    clifpy_logger.propagate = True
    try:
        yield caplog
    finally:
        clifpy_logger.removeHandler(caplog.handler)
        clifpy_logger.propagate = previous


def load_csv_fixture(path, datetime_cols):
    """Read CSV fixture with robust datetime parsing (handles Excel date mangling).

    Excel reformats ISO timestamps (2024-01-01 10:00:00) to short format
    (1/1/24 10:00). pandas.to_datetime handles both formats, so we read
    through pandas first, then convert to a DuckDB relation.
    """
    df = pd.read_csv(str(path), dtype={'hospitalization_id': str})
    for col in datetime_cols:
        if col in df.columns:
            # aware-UTC so fixtures match the tz-aware relations load_data now returns
            df[col] = pd.to_datetime(df[col], format='mixed').dt.tz_localize('UTC')
    return duckdb.sql("SELECT * FROM df")


def to_total_seconds(x):
    """Convert timedelta/interval to total seconds for comparison."""
    if pd.isna(x):
        return None
    if isinstance(x, pd.Timedelta):
        return x.total_seconds()
    if isinstance(x, str):
        negative = x.startswith('-')
        time_str = x.lstrip('-')
        parts = time_str.split(':')
        hours, mins, secs = int(parts[0]), int(parts[1]), float(parts[2])
        total = hours * 3600 + mins * 60 + secs
        return -total if negative else total
    return None


def load_expected(fixtures_dir: Path, filename: str, case: str) -> pd.DataFrame:
    """Load expected CSV filtered to a specific case."""
    sort_cols = ['hospitalization_id', 'start_dttm']
    df = pd.read_csv(
        str(fixtures_dir / filename),
        dtype={'hospitalization_id': str},
    )
    df['start_dttm'] = pd.to_datetime(df['start_dttm'], format='mixed')
    return df[df['case'] == case].sort_values(sort_cols).reset_index(drop=True)


def _compare_column(result_series, expected_series, comparison_type):
    """Compare two series using the specified comparison type.

    Returns a boolean mask where True = mismatch.
    """
    if comparison_type == 'offset':
        r = result_series.apply(to_total_seconds)
        e = expected_series.apply(to_total_seconds)
    elif comparison_type == 'str':
        r = result_series.fillna('')
        e = expected_series.fillna('')
    elif comparison_type == 'Float64':
        r = result_series.astype('Float64')
        e = expected_series.astype('Float64')
        both_na = r.isna() & e.isna()
        close = np.isclose(
            r.to_numpy(dtype='float64', na_value=np.nan),
            e.to_numpy(dtype='float64', na_value=np.nan),
            rtol=1e-9, equal_nan=True,
        )
        return ~pd.array(both_na.to_numpy() | close, dtype='boolean'), r, e
    else:
        # Int64
        r = result_series.astype(comparison_type)
        e = expected_series.astype(comparison_type)

    # NaN-safe equality: both NaN = match, one NaN = mismatch
    both_na = r.isna() & e.isna()
    equal = r == e
    return ~(both_na | equal), r, e


def assert_columns_match(result_df, expected_df, column_specs):
    """Check multiple columns against expected, collecting all failures.

    Parameters
    ----------
    result_df : pd.DataFrame
        Actual output from the subscore function.
    expected_df : pd.DataFrame
        Expected output loaded from CSV (must have 'hospitalization_id',
        'start_dttm', 'notes' columns for error context).
    column_specs : list of (column_name, comparison_type)
        Each tuple is (col, type) where type is one of:
        'Int64', 'Float64', 'str', 'offset'.
    """
    # Row count check first
    assert len(result_df) == len(expected_df), (
        f"Row count mismatch: expected {len(expected_df)}, got {len(result_df)}"
    )

    failures = {}
    for col, ctype in column_specs:
        mismatch_mask, r_vals, e_vals = _compare_column(
            result_df[col], expected_df[col], ctype,
        )
        if mismatch_mask.any():
            ctx = expected_df[['hospitalization_id', 'start_dttm', 'notes']].copy()
            ctx['expected'] = expected_df[col]
            ctx['actual'] = result_df[col]
            failures[col] = ctx[mismatch_mask]

    if failures:
        parts = [f"{len(failures)} column(s) have mismatches:\n"]
        for col, mismatch_df in failures.items():
            n = len(mismatch_df)
            parts.append(f"  Column '{col}' — {n} mismatch(es):")
            parts.append(
                mismatch_df.to_string(index=False, max_colwidth=60)
            )
            parts.append('')
        assert False, '\n'.join(parts)
