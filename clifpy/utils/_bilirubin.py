"""Shared input-side handling of total bilirubin across CLIF versions.

CLIF 2.1 stores total bilirubin as ``lab_category = 'bilirubin_total'``.
CLIF 3.0 merged it into ``'bilirubin'`` (specimen ``plasma_blood``), but the same
category also holds peritoneal / pleural fluid bilirubin, which must not be scored.

Analytics accept both spellings as input; the *output* column stays ``bilirubin_total``.
"""

import polars as pl

BILIRUBIN_INPUT_CATEGORIES = ('bilirubin_total', 'bilirubin')
BILIRUBIN_BLOOD_SPECIMEN = 'plasma_blood'
SPECIMEN_COL = 'lab_specimen_category'


def bilirubin_sql_predicate(cat_col='lab_category', specimen_col=None, lower=False):
    """SQL boolean for 'this lab row is a blood total bilirubin'.

    ``specimen_col=None`` means the frame has no specimen column (it is not referenced).
    ``bilirubin`` rows count only when specimen is NULL or ``plasma_blood``.
    """
    c = f"LOWER({cat_col})" if lower else cat_col
    if specimen_col is None:
        return f"{c} IN ('bilirubin_total', 'bilirubin')"
    return (f"({c} = 'bilirubin_total' OR ({c} = 'bilirubin' AND "
            f"({specimen_col} IS NULL OR LOWER(CAST({specimen_col} AS VARCHAR)) = '{BILIRUBIN_BLOOD_SPECIMEN}')))")


def normalize_bilirubin_polars(lf):
    """Polars: drop body-fluid bilirubin rows and relabel ``bilirubin`` -> ``bilirubin_total``.

    Works on a LazyFrame or DataFrame; the specimen column is only used if present.
    """
    cols = lf.collect_schema().names()
    if SPECIMEN_COL in cols:
        # an all-null specimen column is typed Null, not String, in parquet
        spec = pl.col(SPECIMEN_COL).cast(pl.Utf8)
        lf = lf.filter(
            (pl.col('lab_category') != 'bilirubin')
            | spec.is_null() | (spec.str.to_lowercase() == BILIRUBIN_BLOOD_SPECIMEN)
        )
    return lf.with_columns(
        pl.when(pl.col('lab_category') == 'bilirubin')
        .then(pl.lit('bilirubin_total'))
        .otherwise(pl.col('lab_category'))
        .alias('lab_category')
    )


def normalize_bilirubin_pandas(df):
    """Pandas twin of :func:`normalize_bilirubin_polars` (ASE path). Returns a new frame."""
    cat = df['lab_category'].astype('string').str.lower()
    is_bili = cat == 'bilirubin'
    if SPECIMEN_COL in df.columns:
        spec = df[SPECIMEN_COL].astype('string').str.lower()
        df = df[~(is_bili & spec.notna() & (spec != BILIRUBIN_BLOOD_SPECIMEN)).fillna(False)]
        cat = cat.loc[df.index]
        is_bili = is_bili.loc[df.index]
    df = df.copy()
    df.loc[is_bili.fillna(False), 'lab_category'] = 'bilirubin_total'
    return df


def labs_file_has_specimen(data_directory, filetype):
    """True if ``clif_labs.<filetype>`` has a ``lab_specimen_category`` column (False if unreadable)."""
    import duckdb
    from pathlib import Path
    path = Path(data_directory) / f"clif_labs.{filetype}"
    reader = 'read_parquet' if filetype == 'parquet' else 'read_csv'
    try:
        return SPECIMEN_COL in duckdb.sql(f"SELECT * FROM {reader}('{path}') LIMIT 0").columns
    except Exception:
        return False
