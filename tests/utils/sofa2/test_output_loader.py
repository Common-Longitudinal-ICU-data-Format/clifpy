"""Tests for _load_output_optional: CLIF 2.1 and 3.0 output tables."""

import duckdb

from clifpy.utils.sofa2._core import _load_output_optional

COLS = ['hospitalization_id', 'recorded_dttm', 'output_volume', 'output_group', 'output_unmeasured']
TS = "TIMESTAMPTZ '2024-01-01 10:00:00+00'"


def _write_output_dir(tmp_path, values_sql, col_names):
    duckdb.sql(f"""
        COPY (SELECT * FROM (VALUES {values_sql}) t({col_names}))
        TO '{tmp_path / 'clif_output.parquet'}' (FORMAT parquet)""")
    cfg = tmp_path / 'config.yaml'
    cfg.write_text(f'data_directory: "{tmp_path}"\nfiletype: "parquet"\ntimezone: "UTC"\n')
    return str(cfg)


def _write_3_0(tmp_path, rows):
    """rows: list of (id, group, value, unit) with SQL literals already quoted."""
    values = ', '.join(f"('{h}', {TS}, {g}, {v}, {u})" for h, g, v, u in rows)
    return _write_output_dir(
        tmp_path, values,
        'hospitalization_id, recorded_dttm, output_group, output_value, output_unit')


def test_3_0_ml_rows_are_measured_volumes(tmp_path):
    cfg = _write_3_0(tmp_path, [
        ('H1', "' Urine '", 100, "'mL'"),
        ('H2', "'urine'", 200, "' ML '"),
        ('H3', "'stool'", 300, "'mL'"),
    ])
    rel = _load_output_optional(cfg)
    assert rel.columns == COLS
    assert sorted(rel.select('output_volume', 'output_group', 'output_unmeasured').fetchall()) == \
        [(100.0, 'urine', False), (200.0, 'urine', False)]


def test_3_0_occurrences_are_unmeasured_zero_volume(tmp_path):
    cfg = _write_3_0(tmp_path, [
        ('H1', "'urine'", 1, "'occurrences'"),
        ('H2', "'urine'", 2, "'Occurrences'"),
    ])
    rel = _load_output_optional(cfg)
    rows = rel.select('output_volume', 'output_unmeasured').fetchall()
    assert rows == [(0.0, True), (0.0, True)]


def test_3_0_ml_row_with_null_value_is_kept_as_measured(tmp_path):
    cfg = _write_3_0(tmp_path, [('H1', "'urine'", 'NULL::DOUBLE', "'mL'")])
    rel = _load_output_optional(cfg)
    rows = rel.select('output_volume', 'output_unmeasured').fetchall()
    assert rows == [(None, False)]


def test_3_0_other_units_dropped_with_a_count_only_log(tmp_path, clifpy_caplog):
    cfg = _write_3_0(tmp_path, [
        ('H1', "'urine'", 1.5, "'L'"),
        ('H2', "'urine'", 50, 'NULL::VARCHAR'),
        ('H3', "'urine'", 100, "'mL'"),
    ])
    rel = _load_output_optional(cfg)
    rows = rel.select('output_volume', 'output_unmeasured').fetchall()
    assert rows == [(100.0, False)]
    msgs = [r.getMessage() for r in clifpy_caplog.records]
    assert any('dropped 2 urine rows' in m for m in msgs)
    assert not any(h in m for m in msgs for h in ('H1', 'H2'))


def test_2_1_shape_gains_a_false_flag_only(tmp_path):
    values = ', '.join(f"('{h}', {TS}, '{g}', {v})" for h, g, v in
                       [('H1', 'urine', 100.0), ('H2', 'stool', 300.0)])
    cfg = _write_output_dir(
        tmp_path, values, 'hospitalization_id, recorded_dttm, output_group, output_volume')
    rel = _load_output_optional(cfg)
    assert rel.columns == COLS
    assert rel.select('output_volume', 'output_group', 'output_unmeasured').fetchall() == \
        [(100.0, 'urine', False)]


def test_hybrid_table_honours_output_unit(tmp_path):
    values = ', '.join([
        f"('H1', {TS}, 'urine', 100.0, 100.0, 'mL')",
        f"('H2', {TS}, 'urine', NULL::DOUBLE, 1.0, 'occurrences')",
    ])
    cfg = _write_output_dir(
        tmp_path, values,
        'hospitalization_id, recorded_dttm, output_group, output_volume, output_value, output_unit')
    rel = _load_output_optional(cfg)
    assert sorted(rel.select('output_volume', 'output_unmeasured').fetchall()) == \
        [(0.0, True), (100.0, False)]


def test_partial_3_0_table_warning_names_the_missing_3_0_column(tmp_path, clifpy_caplog):
    values = f"('H1', {TS}, 'urine', 100.0)"
    cfg = _write_output_dir(
        tmp_path, values, 'hospitalization_id, recorded_dttm, output_group, output_value')
    rel = _load_output_optional(cfg)
    assert rel.count('*').fetchone()[0] == 0
    msgs = [r.getMessage() for r in clifpy_caplog.records]
    assert any('output_unit' in m for m in msgs)


def test_missing_table_returns_sentinel_with_flag(tmp_path):
    cfg = tmp_path / 'config.yaml'
    cfg.write_text(f'data_directory: "{tmp_path}"\nfiletype: "parquet"\ntimezone: "UTC"\n')
    rel = _load_output_optional(str(cfg))
    assert rel.columns == COLS
    assert rel.count('*').fetchone()[0] == 0
