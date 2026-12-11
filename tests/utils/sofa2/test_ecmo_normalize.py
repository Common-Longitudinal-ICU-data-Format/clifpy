"""CLIF 2.1 ECMO/MCS vocabularies are normalized to clifpy's codes by the loader."""

import duckdb
import polars as pl
import pytest

from clifpy.utils.sofa2._core import _load_ecmo_optional, _normalize_ecmo
from clifpy.utils.sofa2._utils import _flag_mechanical_cv_support

OUT_COLS = ['hospitalization_id', 'recorded_dttm', 'mcs_group', 'ecmo_configuration_category']


def _rel(rows, columns):
    """Relation from (id, *values) rows; recorded_dttm is a constant 10:00 UTC."""
    data = {'hospitalization_id': [r[0] for r in rows],
            'recorded_dttm': ['2024-01-01 10:00:00+00'] * len(rows)}
    for i, col in enumerate(columns):
        data[col] = [r[i + 1] for r in rows]
    df = pl.DataFrame(data, schema_overrides={c: pl.Utf8 for c in columns})
    return duckdb.sql(
        "FROM df SELECT hospitalization_id, recorded_dttm: recorded_dttm::TIMESTAMPTZ, * EXCLUDE (hospitalization_id, recorded_dttm)"
    )


def _codes(rel):
    return {r[0]: (r[1], r[2]) for r in
            duckdb.sql("FROM rel SELECT hospitalization_id, mcs_group, ecmo_configuration_category").fetchall()}


def test_mcide_2_1_spellings_map_to_clifpy_codes():
    # (config, group) in -> out; note case and spaces
    cases = {'H01': (('v_v', 'ecmo'), ('ecmo', 'vv')), 'H02': ((' V_A ', ' ECMO'), ('ecmo', 'va')),
             'H03': (('v_av', 'ecmo'), ('ecmo', 'va_v')), 'H04': (('vv_a', 'ecmo'), ('ecmo', 'vv_a')),
             'H05': (('vv_v', 'ecmo'), ('ecmo', 'vv')), 'H06': (('v_p', 'ecmo'), ('ecmo', 'v_p')),
             'H07': (('other_unspecified', 'ecmo'), ('ecmo', 'other_unspecified')),
             'H08': ((None, 'IABP'), ('iabp', None)), 'H09': ((None, 'RVAD'), ('temporary_rvad', None)),
             'H10': ((None, 'durable_LVAD'), ('durable_lvad', None)),
             'H11': ((None, 'temporary_LVAD'), ('temporary_lvad', None))}
    rel = _rel([(k, v[0][0], v[0][1]) for k, v in cases.items()],
               ['ecmo_configuration_category', 'mcs_group'])
    out = _normalize_ecmo(rel)
    assert out.columns == OUT_COLS
    assert _codes(out) == {k: v[1] for k, v in cases.items()}


def test_old_layout_keeps_group_and_derives_configuration():
    # no ecmo_configuration_category column
    rows = [('VA_ECMO', 'ECMO'), ('VV_ECMO', 'ECMO'), ('VAV_ECMO', 'ECMO'), ('LAVA_ECMO', 'ECMO'),
            ('Impella_CP', 'temporary_LVAD'), ('iVAC', 'temporary_LVAD'), ('CentriMag_LV', 'temporary_LVAD'),
            ('Impella_RP', 'RVAD'), ('CentriMag_RV', 'RVAD'), ('IABP', 'IABP'), ('HMIII', 'durable_LVAD')]
    expected = {'VA_ECMO': ('ecmo', 'va'), 'VV_ECMO': ('ecmo', 'vv'), 'VAV_ECMO': ('ecmo', 'va_v'),
                'LAVA_ECMO': ('ecmo', 'va'), 'Impella_CP': ('temporary_lvad', None),
                'iVAC': ('temporary_lvad', None), 'CentriMag_LV': ('temporary_lvad', None),
                'Impella_RP': ('temporary_rvad', None), 'CentriMag_RV': ('temporary_rvad', None),
                'IABP': ('iabp', None), 'HMIII': ('durable_lvad', None)}
    rel = _rel([(d, d, g) for d, g in rows], ['device_category', 'mcs_group'])
    out = _normalize_ecmo(rel)
    assert out.columns == OUT_COLS
    assert _codes(out) == expected


def test_device_only_layout_derives_both():
    expected = {'VA_ECMO': ('ecmo', 'va'), 'VV_ECMO': ('ecmo', 'vv'), 'VAV_ECMO': ('ecmo', 'va_v'),
                'LAVA_ECMO': ('ecmo', 'va'), 'Impella_CP': ('impella_lvad', None),
                'Impella_5.5': ('impella_lvad', None), 'Impella_RP': ('temporary_rvad', None),
                'iVAC': ('temporary_lvad', None), 'TandemHeart_LV': ('temporary_lvad', None),
                'TandemHeart_RV': ('temporary_rvad', None), 'CentriMag_LV': ('temporary_lvad', None),
                'CentriMag_RV': ('temporary_rvad', None), 'IABP': ('iabp', None),
                'HeartWare': ('durable_lvad', None), 'HMII': ('durable_lvad', None),
                'HMIII': ('durable_lvad', None)}
    rel = _rel([(d, d) for d in expected], ['device_category'])
    assert _codes(_normalize_ecmo(rel)) == expected


def test_mcide_device_names_without_group():
    expected = {'cardiohelp_ecmo': ('ecmo', None), 'ecmo_other_unspec': ('ecmo', None),
                'impella_rp': ('temporary_rvad', None),
                'impella_rv_other_unspec': ('temporary_rvad', None),
                'impella_lv_other_unspec': ('impella_lvad', None), 'heartmate_3': ('durable_lvad', None),
                'dur_lvad_other_unspec': ('durable_lvad', None),
                'temp_lvad_other_unspec': ('temporary_lvad', None), 'rvad_other_unspec': ('temporary_rvad', None),
                'ivac_2_l': ('temporary_lvad', None), 'something_else': (None, None)}
    rel = _rel([(d, d) for d in expected], ['device_category'])
    assert _codes(_normalize_ecmo(rel)) == expected


def test_underscore_in_device_names_is_literal():
    # 'impellaXrp' and 'vvXecmo' must not match the underscore patterns
    rel = _rel([('H1', 'impellaxrp'), ('H2', 'vvxecmo')], ['device_category'])
    assert _codes(_normalize_ecmo(rel)) == {'H1': ('impella_lvad', None), 'H2': (None, None)}


def test_null_group_falls_back_to_device():
    # mcs_group column present but NULL; a second row has NULL config
    rel = _rel([('H1', None, 'Impella_CP', None), ('H2', None, 'VA_ECMO', None)],
               ['mcs_group', 'device_category', 'ecmo_configuration_category'])
    assert _codes(_normalize_ecmo(rel)) == {'H1': ('impella_lvad', None), 'H2': ('ecmo', 'va')}


def test_normalize_is_idempotent():
    clifpy_codes = _rel([('H1', 'ecmo', 'va'), ('H2', 'ecmo', 'vv_a'), ('H3', 'iabp', None),
                         ('H4', 'temporary_rvad', None)],
                        ['mcs_group', 'ecmo_configuration_category'])
    assert _codes(_normalize_ecmo(clifpy_codes)) == _codes(clifpy_codes)
    mcide = _rel([('H1', 'ecmo', 'v_av'), ('H2', 'ecmo', 'v_v'), ('H3', 'RVAD', None)],
                 ['mcs_group', 'ecmo_configuration_category'])
    once = _normalize_ecmo(mcide)
    assert _codes(_normalize_ecmo(once)) == _codes(once)


def test_table_without_group_or_device_is_returned_unchanged():
    rel = _rel([('H1', 'va')], ['ecmo_configuration_category'])
    assert _normalize_ecmo(rel).columns == rel.columns


def _write_ecmo_dir(tmp_path, select_sql):
    duckdb.sql(f"COPY ({select_sql}) TO '{tmp_path / 'clif_ecmo_mcs.parquet'}' (FORMAT parquet)")
    cfg = tmp_path / 'config.yaml'
    cfg.write_text(f'data_directory: "{tmp_path}"\nfiletype: "parquet"\ntimezone: "UTC"\n')
    return str(cfg)


def test_loader_reads_old_layout_instead_of_skipping(tmp_path):
    cfg = _write_ecmo_dir(tmp_path, """
        SELECT * FROM (VALUES
            ('H1', TIMESTAMPTZ '2024-01-01 10:00:00+00', 'ECMO', 'VA_ECMO'),
            ('H2', TIMESTAMPTZ '2024-01-01 10:00:00+00', NULL, 'Impella_CP')
        ) t(hospitalization_id, recorded_dttm, mcs_group, device_category)""")
    rel = _load_ecmo_optional(cfg)
    assert rel.columns == OUT_COLS
    assert _codes(rel) == {'H1': ('ecmo', 'va'), 'H2': ('impella_lvad', None)}


def test_loader_skips_table_without_group_or_device(tmp_path, clifpy_caplog):
    cfg = _write_ecmo_dir(tmp_path, """
        SELECT 'H1' AS hospitalization_id, TIMESTAMPTZ '2024-01-01 10:00:00+00' AS recorded_dttm,
               'va' AS ecmo_configuration_category""")
    rel = _load_ecmo_optional(cfg)
    assert rel.count('*').fetchone()[0] == 0
    assert any('missing required columns' in r.getMessage() for r in clifpy_caplog.records)


def test_mcide_va_scores_cv_mechanical_support():
    cohort = duckdb.sql("""
        SELECT * FROM (VALUES
            ('H1', TIMESTAMPTZ '2024-01-01 00:00:00+00', TIMESTAMPTZ '2024-01-02 00:00:00+00'),
            ('H2', TIMESTAMPTZ '2024-01-01 00:00:00+00', TIMESTAMPTZ '2024-01-02 00:00:00+00'),
            ('H3', TIMESTAMPTZ '2024-01-01 00:00:00+00', TIMESTAMPTZ '2024-01-02 00:00:00+00')
        ) t(hospitalization_id, start_dttm, end_dttm)""")
    rel = duckdb.sql("""
        SELECT * FROM (VALUES
            ('H1', TIMESTAMPTZ '2024-01-01 10:00:00+00', 'ecmo', NULL, 'v_a'),
            ('H2', TIMESTAMPTZ '2024-01-01 10:00:00+00', NULL, 'Impella_CP', NULL),
            ('H3', TIMESTAMPTZ '2024-01-01 10:00:00+00', 'ecmo', NULL, 'v_v')
        ) t(hospitalization_id, recorded_dttm, mcs_group, device_category, ecmo_configuration_category)""")
    flagged = _flag_mechanical_cv_support(cohort, _normalize_ecmo(rel))
    assert sorted(r[0] for r in flagged.fetchall()) == ['H1', 'H2']
