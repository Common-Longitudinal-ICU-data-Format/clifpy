"""Category normalization and device/mode inference.

Categories are normalized to CLIF 3.0 slugs before any matching; a NULL device is
inferred from the mode (imv, cpap, nippv) or from agreeing neighbours (the waterfall.py
rule, rewritten in DuckDB). t_piece is not advanced support and infers nothing.
"""
import duckdb
import pytest

from clifpy.utils.sofa2._resp import _normalize_and_infer_devices

COLS = ['hospitalization_id', 'recorded_dttm', 'device_category',
        'mode_category', 'fio2_set', 'lpm_set', 'peep_set']


def _rel(rows):
    """Build a resp relation from (dttm_hour, device, mode, fio2, lpm, peep) tuples."""
    values = ',\n'.join(
        "('H1', TIMESTAMP '2024-01-01 %02d:00:00', %s, %s, %s, %s, %s)" % (
            h,
            'NULL' if d is None else "'%s'" % d,
            'NULL' if m is None else "'%s'" % m,
            'NULL' if f is None else f,
            'NULL' if l is None else l,
            'NULL' if pp is None else pp,
        )
        for h, d, m, f, l, pp in rows
    )
    return duckdb.sql(
        "SELECT * FROM (VALUES %s) t(%s)" % (values, ', '.join(COLS))
    )


def _devices(rows):
    out = _normalize_and_infer_devices(_rel(rows), id_name='hospitalization_id')
    return [r[0] for r in duckdb.sql(
        "FROM out SELECT device_category ORDER BY recorded_dttm"
    ).fetchall()]


# --- normalization -----------------------------------------------------------
@pytest.mark.parametrize('raw,slug', [
    ('Room Air', 'room_air'),
    ('Nasal Cannula', 'nasal_cannula'),
    ('High Flow NC', 'hfnc'),
    ('IMV', 'imv'),
    ('room_air', 'room_air'),
    ('hfnc', 'hfnc'),
])
def test_device_category_normalized_to_slug(raw, slug):
    assert _devices([(8, raw, None, None, None, None)]) == [slug]


# --- IMV inference from mode -------------------------------------------------
@pytest.mark.parametrize('mode', [
    'acvc', 'Assist Control-Volume Control',
    'pressure_control', 'Pressure Control',
    'prvc', 'Pressure-Regulated Volume Control',
    'simv', 'SIMV',
    'volume_support', 'Volume Support',
    'aprv',
])
def test_imv_inferred_from_mode(mode):
    assert _devices([(8, None, mode, None, None, None)]) == ['imv']


# --- CPAP / NIPPV inference from mode -----------------------------------------
def test_cpap_or_nippv_inferred_from_ps_or_cpap_mode():
    # footnote g counts CPAP and BiPAP as advanced support, but is_advanced_support
    # reads device_category only — so a NULL device with a CPAP mode must be filled.
    got = _devices([(8, None, 'Pressure Support/CPAP', None, None, None)])
    assert got == ['cpap'], got


@pytest.mark.parametrize('mode', ['avaps', 'AVAPS'])
def test_nippv_inferred_from_avaps_mode(mode):
    # AVAPS (average volume-assured pressure support) is a BiPAP mode, so a NULL
    # device in AVAPS is non-invasive ventilation: advanced support under footnote g.
    assert _devices([(8, None, mode, None, None, None)]) == ['nippv']


# --- t_piece infers nothing ---------------------------------------------------
def test_t_piece_mode_infers_no_device():
    assert _devices([(8, None, 't_piece', None, None, None)]) == [None]


def test_blow_by_mode_infers_no_device():
    assert _devices([(8, None, 'Blow by', None, None, None)]) == [None]


# --- existing device is never overwritten --------------------------------
def test_existing_device_not_overwritten_by_mode_inference():
    assert _devices([(8, 'Nasal Cannula', 'simv', None, None, None)]) == ['nasal_cannula']


# --- neighbour inference (borrowed from waterfall.py:216-234) ------------
def test_imv_inferred_when_both_neighbours_are_imv():
    rows = [(8, 'IMV', None, None, None, None),
            (9, None, None, 0.5, None, None),
            (10, 'IMV', None, None, None, None)]
    assert _devices(rows) == ['imv', 'imv', 'imv']


def test_nippv_inferred_when_both_neighbours_are_nippv():
    rows = [(8, 'NIPPV', None, None, None, None),
            (9, None, None, 0.5, None, None),
            (10, 'NIPPV', None, None, None, None)]
    assert _devices(rows) == ['nippv', 'nippv', 'nippv']


def test_no_inference_when_neighbours_disagree():
    rows = [(8, 'IMV', None, None, None, None),
            (9, None, None, 0.5, None, None),
            (10, 'Nasal Cannula', None, None, None, None)]
    assert _devices(rows) == ['imv', None, 'nasal_cannula']



@pytest.mark.parametrize('device', ['room_air', 'nasal_cannula', 'face_mask', 'hfnc'])
def test_neighbour_inference_only_for_imv_and_nippv(device):
    """An empty row between two room-air rows is not evidence of room air: inferring
    it would make an old FiO2 look freshly charted."""
    rows = [(8, device, None, None, None, None), (9, None, None, None, None, None),
            (10, device, None, None, None, None)]
    assert _devices(rows)[1] is None
