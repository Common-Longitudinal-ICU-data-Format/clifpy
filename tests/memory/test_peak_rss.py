"""Peak memory of today's ASE and SOFA-97 on synthetic 10k. Run: pytest -m slow tests/memory.

Each utility runs in its own subprocess with today's code and no DuckDB limit; the 2 GB
limit arrives with the shared session in WP2. On conforming 2.1 synthetic data
(synthetic_clif v0.8.0) ASE peaks at about 1.8 GB and passes; SOFA-97 peaks at about 3.6 GB
and fails: that is the baseline. Non-CLIF-2.1 data fails with a "not CLIF 2.1" message.
Results (aggregates only) go to output/memory/<utility>.json.
"""
import json
import subprocess
import sys

import pytest

from tests.baselines.regenerate import REPO
from tests.baselines.synth import synth_dir

pytestmark = [pytest.mark.slow,
              pytest.mark.skipif(sys.platform == 'win32', reason='needs the resource module')]
LIMIT_BYTES = 3 * 1024 ** 3


@pytest.mark.parametrize('utility', ['ase', 'sofa_polars'])
def test_peak_rss_under_3gb(utility):
    data = synth_dir()
    if data is None:
        pytest.skip('synthetic 10k not found: set CLIF_SYNTH_10K or place it next to the main checkout')
    out_dir = REPO / 'output' / 'memory'
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f'{utility}.json'
    out.unlink(missing_ok=True)
    proc = subprocess.run([sys.executable, str(REPO / 'tests' / 'memory' / '_child.py'), utility, str(data), str(out)],
                          timeout=7200, cwd=out_dir, capture_output=True, text=True)
    tail = '\n'.join(proc.stderr.splitlines()[-20:])  # synthetic data only
    assert out.exists(), f'child died without a result (exit {proc.returncode}):\n{tail}'
    result = json.loads(out.read_text(encoding='utf-8'))
    assert result['status'] == 'ok', f'{utility} crashed: {json.dumps(result)}\n{tail}'
    assert result['peak_rss_bytes'] < LIMIT_BYTES, (
        f"{utility} peak {result['peak_rss_bytes'] / 1024 ** 3:.2f} GB: {json.dumps(result)}")
