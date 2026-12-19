"""Total bilirubin input handling across CLIF versions.

CLIF 2.1: lab_category = 'bilirubin_total'.
CLIF 3.0: lab_category = 'bilirubin' (specimen plasma_blood); the same category also
holds peritoneal / pleural fluid bilirubin, which must be ignored. Output column names
stay 'bilirubin_total'.
"""

from datetime import datetime

import duckdb
import pandas as pd
import polars as pl
import pytest

from clifpy.utils._bilirubin import bilirubin_sql_predicate
from clifpy.utils.sofa2._liver import _calculate_liver_subscore
from clifpy.utils.sofa2._utils import SOFA2Config, _agg_labs
from clifpy.utils.sofa_polars import _load_labs

T0 = datetime(2024, 1, 1, 8)
T1 = datetime(2024, 1, 1, 12)
T2 = datetime(2024, 1, 2, 8)

# (case id, lab_category, specimen, value, expected bilirubin_total or None, expected liver score or None)
# SOFA2 liver: >12 -> 4, <=12 -> 3 ... ; 4.0 -> 2 (SOFA-2), SOFA-1 (polars): >=2 -> 2
CASES = [
    ('v30_blood',   'bilirubin',       'plasma_blood', 4.0, 4.0),
    ('v30_perit',   'bilirubin',       'peritoneal',   9.0, None),
    ('v30_pleural', 'bilirubin',       'pleural',      9.0, None),
    ('v21_total',   'bilirubin_total', None,           4.0, 4.0),
    ('v30_null',    'bilirubin',       None,           4.0, 4.0),
]


def _labs_pdf(with_specimen=True):
    rows = []
    for hid, cat, spec, val, _ in CASES:
        r = {'hospitalization_id': hid, 'lab_collect_dttm': T1, 'lab_result_dttm': T1,
             'lab_category': cat, 'lab_value_numeric': val}
        if with_specimen:
            r['lab_specimen_category'] = spec
        rows.append(r)
    return pd.DataFrame(rows)


def _cohort_pdf():
    return pd.DataFrame({'hospitalization_id': [c[0] for c in CASES],
                         'start_dttm': T0, 'end_dttm': T2})


EXPECTED = {c[0]: c[4] for c in CASES}


@pytest.mark.parametrize('with_specimen', [True, False])
def test_sofa2_liver_accepts_both_spellings(with_specimen):
    labs = _labs_pdf(with_specimen)
    cohort = _cohort_pdf()
    if not with_specimen:
        # no specimen column: nothing to exclude, every bilirubin spelling is scored
        expected = {c[0]: c[3] for c in CASES}
    else:
        expected = EXPECTED
    labs_rel = duckdb.sql("SELECT * FROM labs")
    cohort_rel = duckdb.sql("SELECT * FROM cohort")
    res = _calculate_liver_subscore(cohort_rel, labs_rel, SOFA2Config()).df().set_index('hospitalization_id')
    for hid, bili in expected.items():
        got = res.loc[hid, 'bilirubin_total']
        if bili is None:
            assert pd.isna(got), hid
            assert pd.isna(res.loc[hid, 'sofa2_liver']), hid
        else:
            assert got == bili, hid
            assert res.loc[hid, 'sofa2_liver'] == (2 if bili == 4.0 else 3), hid


def test_sofa2_agg_labs_output_column_and_exclusion():
    labs, cohort = _labs_pdf(), _cohort_pdf()
    res = _agg_labs(duckdb.sql("SELECT * FROM cohort"), duckdb.sql("SELECT * FROM labs")).df()
    res = res.set_index('hospitalization_id')
    assert res.loc['v30_blood', 'bilirubin_total'] == 4.0
    assert res.loc['v21_total', 'bilirubin_total'] == 4.0
    assert res.loc['v30_null', 'bilirubin_total'] == 4.0
    for hid in ('v30_perit', 'v30_pleural'):
        assert hid not in res.index or pd.isna(res.loc[hid, 'bilirubin_total'])


def test_sql_predicate_without_specimen_column_does_not_reference_it():
    assert 'specimen' not in bilirubin_sql_predicate('lab_category')
    assert 'LOWER(lab_category)' in bilirubin_sql_predicate('lab_category', None, lower=True)


@pytest.mark.parametrize('with_specimen', [True, False])
def test_pandas_normalizer_used_by_ase(with_specimen):
    """ASE relabels via normalize_bilirubin_pandas before its SQL (which uses 'bilirubin_total')."""
    from clifpy.utils._bilirubin import normalize_bilirubin_pandas
    labs = _labs_pdf(with_specimen)
    labs.loc[len(labs)] = labs.iloc[0].to_dict() | {'hospitalization_id': 'upper', 'lab_category': 'Bilirubin'}
    out = normalize_bilirubin_pandas(labs)
    assert set(out['lab_category']) == {'bilirubin_total'}
    expected = {'v30_blood', 'v21_total', 'v30_null', 'upper'}
    if not with_specimen:
        expected |= {'v30_perit', 'v30_pleural'}
    assert set(out['hospitalization_id']) == expected
    assert 'bilirubin' in set(labs['lab_category'].str.lower())  # input frame not mutated


def test_legacy_pandas_sofa_wide_bilirubin_column():
    """Legacy wide-frame SOFA maps a 3.0 'bilirubin' column onto bilirubin_total."""
    from clifpy.utils.sofa import compute_sofa
    wide = pd.DataFrame({'hospitalization_id': ['a', 'b'], 'event_time': [T1, T1],
                         'bilirubin': [4.0, 13.0]})
    for col in ('creatinine', 'platelet_count', 'po2_arterial', 'map', 'spo2', 'gcs_total',
                'fio2_set', 'norepinephrine_mcg_kg_min', 'epinephrine_mcg_kg_min',
                'dopamine_mcg_kg_min', 'dobutamine_mcg_kg_min'):
        wide[col] = float('nan')
    wide['device_category'] = 'Room Air'
    res = compute_sofa(wide, id_name='hospitalization_id').set_index('hospitalization_id')
    assert res.loc['a', 'sofa_liver'] == 2
    assert res.loc['b', 'sofa_liver'] == 4


@pytest.fixture
def polars_dir(tmp_path):
    def _write(with_specimen):
        d = tmp_path / ('spec' if with_specimen else 'nospec')
        d.mkdir()
        pdf = _labs_pdf(with_specimen)[[c for c in _labs_pdf(with_specimen).columns if c != 'lab_collect_dttm']]
        pdf['lab_value'] = pdf['lab_value_numeric'].astype(str)
        pl.from_pandas(pdf).write_parquet(d / 'clif_labs.parquet')
        return str(d)
    return _write


@pytest.mark.parametrize('with_specimen', [True, False])
def test_sofa_polars_load_labs(polars_dir, with_specimen):
    d = polars_dir(with_specimen)
    cohort = pl.from_pandas(_cohort_pdf())
    out = _load_labs(d, 'parquet', [c[0] for c in CASES], cohort).collect().to_pandas()
    assert set(out['lab_category']) == {'bilirubin_total'}  # relabelled to the output name
    kept = set(out['hospitalization_id'])
    if with_specimen:
        assert kept == {'v30_blood', 'v21_total', 'v30_null'}
    else:
        assert kept == {c[0] for c in CASES}


# --- specimen column present but entirely null (the bundled 2.1 demo is written this way) ---

def test_sofa_polars_load_labs_all_null_specimen(tmp_path):
    """An all-null specimen column is typed Null in parquet; string methods must not crash on it."""
    pdf = _labs_pdf(with_specimen=False).drop(columns='lab_collect_dttm')
    pdf['lab_value'] = pdf['lab_value_numeric'].astype(str)
    lf = pl.from_pandas(pdf).with_columns(pl.lit(None).alias('lab_specimen_category'))
    assert lf.schema['lab_specimen_category'] == pl.Null
    lf.write_parquet(tmp_path / 'clif_labs.parquet')
    cohort = pl.from_pandas(_cohort_pdf())
    out = _load_labs(str(tmp_path), 'parquet', [c[0] for c in CASES], cohort).collect()
    assert set(out['lab_category']) == {'bilirubin_total'}
    assert set(out['hospitalization_id']) == {c[0] for c in CASES}  # null specimen excludes nothing


def test_sql_predicate_all_null_non_string_specimen():
    """DuckDB reads an all-null parquet column as a non-string type; LOWER() needs the cast."""
    pred = bilirubin_sql_predicate('lab_category', 'lab_specimen_category')
    n = duckdb.sql(f"""
        SELECT COUNT(*) FROM (
            SELECT 'bilirubin' AS lab_category, NULL::INTEGER AS lab_specimen_category
            UNION ALL SELECT 'bilirubin_total', NULL::INTEGER)
        WHERE {pred}""").fetchone()[0]
    assert n == 2
