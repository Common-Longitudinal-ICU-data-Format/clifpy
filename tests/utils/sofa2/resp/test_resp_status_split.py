"""Support status from the episode at the gas, not from the matched FiO2 row.

The FiO2 value and the support status are two
different lookups: the value is the most recent FiO2 at or before the gas; the
status is the device state active at the gas. A joint lookup reads the status
off whatever row supplied the FiO2, which (a) discards the device information on
rows that record a device but no FiO2, and (b) lets a stale FiO2 drag a stale
status along with it.

Clock times are hours after 2024-01-01 00:00.
"""
import pytest

from test_resp_per_event import INTUBATION_GAS, INTUBATION_RESP, _events


def test_support_status_from_episode_not_from_matched_fio2_row():
    """Intubation under `unconstrained`: the value is the NC 0.40, the status is IMV.

    Correct status with a stale value is what MIMIC computes. Whether it changes
    the score depends on the ratio band: P/F 175 scores 2 either way under SOFA-2;
    a P/F at or below 150 scores 3 instead of 2 (pinned in test_resp_window_agg).
    """
    got = _events(INTUBATION_RESP, labs=INTUBATION_GAS, fio2_lookback_scope='unconstrained')
    assert got[0]['fio2_imputed'] == pytest.approx(0.40)
    assert got[0]['device_category'] == 'imv'
    assert got[0]['is_advanced_support'] == 1


def test_null_device_fio2_row_does_not_strip_support_status():
    """A setting row charted between device rows supplies the FiO2, not the device."""
    got = _events([(0, 'imv', 0.5), (1, None, 0.6)], labs=[(1.5, 90.0)])
    assert got[0]['fio2_imputed'] == pytest.approx(0.6)
    assert got[0]['device_category'] == 'imv'
    assert got[0]['is_advanced_support'] == 1


def test_gas_with_no_episode_treated_as_not_advanced():
    """No episode means not advanced. The IMV episode expires at 14:00; the 20:00
    gas is outside it.

    A long pf_sf_expiry lets the gas still reach the 00:00 IMV FiO2, so the value
    and the status genuinely disagree.
    """
    got = _events([(0, 'imv', 0.5)], labs=[(20, 60.0)],
                  fio2_lookback_scope='unconstrained', pf_sf_expiry_hours=24)
    assert got[0]['fio2_imputed'] == pytest.approx(0.5)
    assert got[0]['device_category'] is None
    assert got[0]['is_advanced_support'] == 0


@pytest.mark.parametrize('scope', ['unconstrained', 'same_episode_else_flagged'])
def test_support_status_unaffected_by_fio2_scope(scope):
    got = _events(INTUBATION_RESP, labs=INTUBATION_GAS, fio2_lookback_scope=scope)
    assert got[0]['is_advanced_support'] == 1


def test_status_is_latest_device_when_boundary_none():
    """Under `none` one episode spans every device, so the status is the most
    recent device charted at or before the gas — not the FiO2 row's."""
    got = _events([(0, 'nasal_cannula', 0.4), (2, 'imv', None)], labs=[(3, 60.0)],
                  resp_episode_boundary='none')
    assert got[0]['fio2_imputed'] == pytest.approx(0.4)
    assert got[0]['device_category'] == 'imv'
    assert got[0]['is_advanced_support'] == 1


def test_non_advanced_device_status():
    got = _events([(0, 'nasal_cannula', None), (0.5, None, 0.3)], labs=[(1, 60.0)])
    assert got[0]['device_category'] == 'nasal_cannula'
    assert got[0]['is_advanced_support'] == 0
