"""FiO2 timeline with imputation and fio2_source_dttm.

The pairing expiry is measured from the FiO2's ORIGINAL charting time, so the
source timestamp travels with the value through the forward-fill. NULL-device
rows stay in the timeline. Nasal-cannula FiO2 comes from the 1-10 L/min table
(lpm rounded half-to-even), NULL otherwise. ``fio2_source_dttm`` must be
timezone-aware like the columns it is compared against.
"""
import duckdb
import pytest

from clifpy.utils.sofa2._resp import (
    _build_fio2_timeline,
    _build_resp_episodes,
    _normalize_and_infer_devices,
)
from clifpy.utils.sofa2._utils import SOFA2Config

COLS = ['hospitalization_id', 'recorded_dttm', 'device_category',
        'mode_category', 'fio2_set', 'lpm_set', 'peep_set']
BASE = "TIMESTAMP '2024-01-01 00:00:00'"
BASE_TZ = "TIMESTAMPTZ '2024-01-01 00:00:00+00'"


def _lit(v):
    # Typed NULL: an all-NULL column would otherwise infer INTEGER, where the CLIF
    # schema declares the category columns VARCHAR.
    return 'NULL::VARCHAR' if v is None else "'%s'" % v


def _rel(rows, base=BASE):
    """rows: (hour_offset, device, mode, fio2, lpm)."""
    values = ',\n'.join(
        "('H1', %s + INTERVAL '%d minutes', %s, %s, %s, %s, NULL::DOUBLE)" % (
            base, int(h * 60), _lit(d), _lit(m),
            'NULL::DOUBLE' if f is None else '%r::DOUBLE' % f,
            'NULL::DOUBLE' if lpm is None else '%r::DOUBLE' % lpm,
        )
        for h, d, m, f, lpm in rows
    )
    return duckdb.sql("SELECT * FROM (VALUES %s) t(%s)" % (values, ', '.join(COLS)))


def _timeline(rel, **cfg_kw):
    cfg = SOFA2Config(**cfg_kw)
    eps = _build_resp_episodes(rel, cfg, id_name='hospitalization_id')
    return _build_fio2_timeline(eps, cfg, id_name='hospitalization_id')


def _fio2(rows, **cfg_kw):
    out = _timeline(_rel(rows), **cfg_kw)
    return duckdb.sql(
        "FROM out SELECT fio2_imputed, fio2_source_dttm ORDER BY recorded_dttm"
    ).fetchall()


def _hour(h):
    return duckdb.sql("SELECT %s + INTERVAL '%d minutes'" % (BASE, int(h * 60))).fetchone()[0]


# --- room air ---------------------------------------------------------------
def test_room_air_imputed_021():
    """2.1 vocabulary reaches the imputation through normalization."""
    rel = _normalize_and_infer_devices(
        _rel([(0, 'Room Air', None, None, None)]), id_name='hospitalization_id')
    out = _timeline(rel)
    assert duckdb.sql("FROM out SELECT fio2_imputed").fetchone()[0] == pytest.approx(0.21)


def test_room_air_imputed_on_30_vocabulary():
    assert _fio2([(0, 'room_air', None, None, None)])[0][0] == pytest.approx(0.21)


# --- nasal cannula lpm table -------------------------------------------------
@pytest.mark.parametrize('lpm, expected', [
    (1, 0.24), (2, 0.28), (3, 0.32), (4, 0.36), (5, 0.40),
    (6, 0.44), (7, 0.48), (8, 0.52), (9, 0.56), (10, 0.60),
])
def test_nasal_cannula_lpm_lookup_table(lpm, expected):
    assert _fio2([(0, 'nasal_cannula', None, None, lpm)])[0][0] == pytest.approx(expected)


@pytest.mark.parametrize('lpm, expected', [
    (2.5, 0.28),   # half-to-even: 2.5 -> 2
    (3.5, 0.36),   # 3.5 -> 4
    (1.4, 0.24),
    (10.4, 0.60),
])
def test_nasal_cannula_fractional_lpm_rounds_like_reference(lpm, expected):
    assert _fio2([(0, 'nasal_cannula', None, None, lpm)])[0][0] == pytest.approx(expected)


@pytest.mark.parametrize('lpm', [11, 10.6, 15, 1210])
def test_nasal_cannula_lpm_above_10_yields_null(lpm):
    assert _fio2([(0, 'nasal_cannula', None, None, lpm)])[0][0] is None


@pytest.mark.parametrize('lpm', [0, -1, 0.4, 0.5])
def test_nasal_cannula_zero_or_negative_lpm_yields_null(lpm):
    assert _fio2([(0, 'nasal_cannula', None, None, lpm)])[0][0] is None


def test_nasal_cannula_null_lpm_yields_null():
    """No flow charted means no defensible FiO2 estimate."""
    assert _fio2([(0, 'nasal_cannula', None, None, None)])[0][0] is None


def test_charted_fio2_wins_over_lpm_imputation():
    assert _fio2([(0, 'nasal_cannula', None, 0.30, 4)])[0][0] == pytest.approx(0.30)


def test_other_device_without_charted_fio2_yields_null():
    assert _fio2([(0, 'face_mask', None, None, 10)])[0][0] is None


# --- fio2_source_dttm ---------------------------------------------------------
def test_fio2_source_dttm_is_original_charting_time_after_fill():
    got = _fio2([(0, 'imv', None, 0.5, None), (3, 'imv', None, None, None),
                 (6, 'imv', None, None, None)])
    assert [r[0] for r in got] == [pytest.approx(0.5)] * 3
    assert [r[1] for r in got] == [_hour(0)] * 3, \
        'filled rows must carry the charting time, not their own recorded_dttm'


def test_fio2_source_dttm_null_when_no_fio2():
    got = _fio2([(0, 'imv', None, None, None)])
    assert got[0] == (None, None)


def test_fio2_fill_crosses_null_device_row():
    got = _fio2([(0, 'imv', None, 0.5, None), (1, None, None, None, None),
                 (2, 'imv', None, None, None)])
    assert [r[0] for r in got] == [pytest.approx(0.5)] * 3
    assert got[2][1] == _hour(0)


def test_null_device_row_fio2_is_retained_and_fills_forward():
    """A NULL-device row carries no device information but real FiO2."""
    got = _fio2([(0, 'imv', None, 0.5, None), (1, None, None, 0.6, None),
                 (2, 'imv', None, None, None)])
    assert got[1] == (pytest.approx(0.6), _hour(1))
    assert got[2] == (pytest.approx(0.6), _hour(1))


def test_fio2_fill_resets_at_episode_boundary():
    """Intubation: the nasal-cannula FiO2 must not carry onto the new IMV episode."""
    got = _fio2([(0, 'nasal_cannula', None, 0.4, None), (1, 'imv', None, None, None),
                 (2, 'imv', None, None, None)])
    assert got[0][0] == pytest.approx(0.4)
    assert got[1] == (None, None) and got[2] == (None, None)


def test_fio2_fill_resets_at_episode_expiry():
    got = _fio2([(0, 'imv', None, 0.5, None), (15, 'imv', None, None, None)])
    assert got[1] == (None, None), 'fill crossed a 15h silence past the 14h expiry'


def test_fio2_fill_follows_selected_granularity():
    """Under mode_category, a mode change on the same device resets the fill."""
    rows = [(0, 'imv', 'acvc', 0.5, None), (1, 'imv', 'simv', None, None)]
    assert _fio2(rows)[1][0] == pytest.approx(0.5)
    assert _fio2(rows, resp_episode_boundary='mode_category')[1] == (None, None)


def test_rows_outside_any_episode_do_not_fill_from_each_other():
    """No episode means no device state to carry a setting across."""
    got = _fio2([(0, None, None, 0.5, None), (1, None, None, None, None)])
    assert got[0] == (pytest.approx(0.5), _hour(0))
    assert got[1] == (None, None)


def test_timeline_keeps_every_row_and_the_episode_columns():
    out = _timeline(_rel([(0, 'imv', None, 0.5, None), (1, None, None, None, None)]))
    assert duckdb.sql("FROM out SELECT COUNT(*)").fetchone()[0] == 2
    for col in ('_ep_device_category', '_ep_mode_category', '_ep_mode_name',
                '_ep_start_dttm', '_ep_end_dttm', 'fio2_imputed', 'fio2_source_dttm'):
        assert col in out.columns


# --- timezone-aware source timestamp ------------------------------------------
@pytest.mark.parametrize('expiry', [14.0, None])
def test_fio2_source_dttm_is_timezone_aware(expiry):
    """The repo's load paths are tz-aware; the new column must be too.

    Also exercises the no-expiry branch, whose far-future episode end is a naive
    literal that must not break comparisons against an aware recorded_dttm.
    """
    rel = _rel([(0, 'imv', None, 0.5, None), (3, 'imv', None, None, None)], base=BASE_TZ)
    out = _timeline(rel, resp_episode_expiry_hours=expiry)
    types = dict(zip(out.columns, [str(t) for t in out.types]))
    assert types['fio2_source_dttm'] == 'TIMESTAMP WITH TIME ZONE'
    gap = duckdb.sql("""
        FROM out
        SELECT gap: TIMESTAMPTZ '2024-01-01 04:00:00+00' - fio2_source_dttm
        ORDER BY recorded_dttm DESC LIMIT 1
    """).fetchone()[0]
    assert gap.total_seconds() == 4 * 3600


# --- lpm charted on a NULL-device row inside an episode ---------------------
def test_lpm_on_null_device_row_imputed_from_episode_device():
    """A flow setting charted without a device, inside a nasal-cannula episode, is
    nasal-cannula flow: the row's own lpm is real evidence."""
    got = _fio2([(0, 'nasal_cannula', None, None, None), (0.5, None, None, None, 2)])
    assert got[1] == (pytest.approx(0.28), _hour(0.5))


def test_lpm_on_null_device_row_outside_nc_episode_not_imputed():
    assert _fio2([(0, 'imv', None, None, None), (0.5, None, None, None, 2)])[1] == (None, None)
    assert _fio2([(0.5, None, None, None, 2)])[0] == (None, None), 'no episode, no device'


def test_room_air_not_imputed_on_null_device_row():
    """An empty NULL-device row is not evidence; it must not refresh the FiO2's age."""
    got = _fio2([(0, 'room_air', None, None, None), (3, None, None, None, None)])
    assert got[1] == (pytest.approx(0.21), _hour(0)), 'source time refreshed by an empty row'
