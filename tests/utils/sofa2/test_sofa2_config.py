"""Tests for SOFA2Config resp parameters.

Covers the pf_sf_tolerance_hours -> pf_sf_expiry_hours rename with a
deprecation alias, and the three respiratory episode / lookback parameters.
"""
import pytest

from clifpy.utils.sofa2._utils import SOFA2Config


def test_pf_sf_tolerance_hours_alias_warns_and_maps():
    with pytest.warns(DeprecationWarning, match='pf_sf_expiry_hours'):
        cfg = SOFA2Config(pf_sf_tolerance_hours=2.0)
    assert cfg.pf_sf_expiry_hours == 2.0


def test_new_resp_parameter_defaults():
    cfg = SOFA2Config()
    assert cfg.pf_sf_expiry_hours == 4.0
    assert cfg.resp_episode_boundary == 'device_category'
    assert cfg.resp_episode_expiry_hours == 14.0
    assert cfg.fio2_lookback_scope == 'same_episode'


def test_no_warning_when_using_new_name():
    import warnings
    with warnings.catch_warnings():
        warnings.simplefilter('error', DeprecationWarning)
        cfg = SOFA2Config(pf_sf_expiry_hours=3.0)
    assert cfg.pf_sf_expiry_hours == 3.0


@pytest.mark.parametrize('field,bad', [
    ('resp_episode_boundary', 'device'),
    ('resp_episode_boundary', 'mode_cat'),
    ('fio2_lookback_scope', 'nearest'),
])
def test_invalid_enum_values_rejected(field, bad):
    with pytest.raises(ValueError):
        SOFA2Config(**{field: bad})


@pytest.mark.parametrize('value', ['none', 'device_category', 'mode_category', 'mode_name'])
def test_valid_episode_boundary_values(value):
    assert SOFA2Config(resp_episode_boundary=value).resp_episode_boundary == value


@pytest.mark.parametrize('value', ['unconstrained', 'same_episode', 'same_episode_else_flagged'])
def test_valid_lookback_scope_values(value):
    assert SOFA2Config(fio2_lookback_scope=value).fio2_lookback_scope == value


def test_missing_mode_fill_defaults_to_forward_backward():
    assert SOFA2Config().resp_missing_mode_fill == 'forward_backward'


@pytest.mark.parametrize('value', ['forward_backward', 'forward'])
def test_valid_missing_mode_fill_values(value):
    assert SOFA2Config(resp_missing_mode_fill=value).resp_missing_mode_fill == value


@pytest.mark.parametrize('bad', ['backward', 'none', 'value'])
def test_invalid_missing_mode_fill_rejected(bad):
    with pytest.raises(ValueError, match='resp_missing_mode_fill'):
        SOFA2Config(resp_missing_mode_fill=bad)


def test_episode_expiry_accepts_none_for_no_expiry():
    assert SOFA2Config(resp_episode_expiry_hours=None).resp_episode_expiry_hours is None



def test_alias_not_reapplied_by_dataclasses_replace():
    import dataclasses
    with pytest.warns(DeprecationWarning):
        cfg = SOFA2Config(pf_sf_tolerance_hours=2.0)
    assert dataclasses.replace(cfg, pf_sf_expiry_hours=6.0).pf_sf_expiry_hours == 6.0


def test_conflicting_alias_and_new_name_rejected():
    with pytest.warns(DeprecationWarning), pytest.raises(ValueError, match='pf_sf_expiry_hours'):
        SOFA2Config(pf_sf_tolerance_hours=2.0, pf_sf_expiry_hours=6.0)


@pytest.mark.parametrize('field, bad', [
    ('pf_sf_expiry_hours', 0), ('pf_sf_expiry_hours', -1), ('pf_sf_expiry_hours', float('inf')),
    ('pf_sf_expiry_hours', None), ('resp_episode_expiry_hours', 0),
    ('resp_episode_expiry_hours', -2), ('resp_episode_expiry_hours', float('inf')),
    ('resp_lookback_hours', -1),
])
def test_resp_time_parameters_validated(field, bad):
    """0 would silently pair nothing; inf and None would crash deep in SQL."""
    with pytest.raises(ValueError, match=field):
        SOFA2Config(**{field: bad})
