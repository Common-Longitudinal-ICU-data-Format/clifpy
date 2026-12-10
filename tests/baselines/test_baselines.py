"""Each utility's current output on 2.1 data matches its saved aggregates.

A deliberate result change regenerates the file (python -m tests.baselines.regenerate)
and is listed as a declared change on the card. ASE and MDRO need the synthetic 10k
data (env CLIF_SYNTH_10K) and are slow.
"""
import json
import math

import pytest

from tests.baselines import regenerate as rg
from tests.baselines.synth import ASE_TABLES, MDRO_TABLES, check_conforming


def _same(a, b, path=''):
    if isinstance(a, float) or isinstance(b, float):
        assert isinstance(a, (int, float)) and isinstance(b, (int, float)), path
        assert math.isclose(a, b, rel_tol=1e-9, abs_tol=0), f'{path}: {a} != {b}'
    elif isinstance(a, dict):
        assert isinstance(b, dict) and a.keys() == b.keys(), f'{path}: keys {sorted(a)} != {sorted(b)}'
        for k in a:
            _same(a[k], b[k], f'{path}/{k}')
    else:
        assert a == b, f'{path}: {a} != {b}'


def _check(name):
    path = rg.HERE / f'{name}.json'
    if not path.exists():
        pytest.fail(f'baseline {path.name} has not been generated yet: run '
                    f'`uv run --frozen python -m tests.baselines.regenerate {name}` against synth_clif_10k')
    saved = json.loads(path.read_text(encoding='utf-8'))
    _same(json.loads(json.dumps(rg.build(name))), saved)  # json round trip: same types as the file


@pytest.mark.parametrize('name', rg.DEMO_NAMES)
def test_demo_baseline(name):
    _check(name)


@pytest.mark.slow
@pytest.mark.parametrize('name', rg.SLOW_NAMES)
def test_synthetic_baseline(name):
    if rg.synth_dir() is None:
        pytest.skip('synthetic 10k not found: set CLIF_SYNTH_10K or place it next to the main checkout')
    check_conforming(rg.synth_dir(), ASE_TABLES if name == 'ase' else MDRO_TABLES)
    _check(name)
