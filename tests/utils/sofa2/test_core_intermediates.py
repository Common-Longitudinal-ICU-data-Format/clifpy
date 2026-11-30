"""_core.py helpers: intermediate republishing and the resp load columns."""
from clifpy.utils.sofa2._core import _prefix_intermediates, _resp_load_columns
from clifpy.utils.sofa2._utils import SOFA2Config


def test_core_republishes_resp_intermediates():
    got = _prefix_intermediates('resp', {'resp_per_event': 1, 'ecmo_flag': 2, 'fio2_timeline': 3})
    assert got == {'resp_per_event': 1, 'resp_ecmo_flag': 2, 'resp_fio2_timeline': 3}


def test_prefix_not_doubled_but_other_prefixes_kept():
    got = _prefix_intermediates('cv', {'cv_x': 1, 'resp_y': 2})
    assert got == {'cv_x': 1, 'cv_resp_y': 2}



def test_resp_load_skips_optional_mode_name_by_default():
    """mode_name is optional in the schema; loading it unconditionally fails sites
    without it even when the episode boundary never reads it."""
    cols = _resp_load_columns(SOFA2Config())
    assert 'mode_name' not in cols
    assert {'device_category', 'mode_category', 'fio2_set', 'lpm_set', 'peep_set'} <= set(cols)


def test_resp_load_requests_mode_name_when_boundary_needs_it():
    assert 'mode_name' in _resp_load_columns(SOFA2Config(resp_episode_boundary='mode_name'))
