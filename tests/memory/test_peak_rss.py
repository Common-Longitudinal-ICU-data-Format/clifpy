"""Peak memory of today's ASE and SOFA-97 on synthetic 10k. Run: pytest -m slow tests/memory.

Each utility runs in its own subprocess with today's code and no DuckDB limit; the 2 GB
limit arrives with the shared session in WP2. Both are expected to fail today: that is
the baseline. Results (aggregates only) go to output/memory/<utility>.json.
"""
import json
import subprocess
import sys

import pytest

from tests.baselines.regenerate import REPO, synth_dir

pytestmark = [pytest.mark.slow,
              pytest.mark.skipif(sys.platform == 'win32', reason='needs the resource module')]
LIMIT_BYTES = 3 * 1024 ** 3


@pytest.mark.parametrize('utility', ['ase', 'sofa_polars'])
def test_peak_rss_under_3gb(utility):
    data = synth_dir()
    if data is None:
        pytest.skip('synthetic 10k not found: set CLIF_SYNTH_10K or place it at ../synthetic_clif/synth_clif_10k')
    out = REPO / 'output' / 'memory' / f'{utility}.json'
    out.parent.mkdir(parents=True, exist_ok=True)
    out.unlink(missing_ok=True)
    proc = subprocess.run([sys.executable, str(REPO / 'tests' / 'memory' / '_child.py'), utility, str(data), str(out)],
                          capture_output=True, text=True)
    assert out.exists(), f'child died without a result (exit {proc.returncode})'
    result = json.loads(out.read_text())
    assert result['status'] == 'ok', f"{utility} raised {result['error']}: {result['message']}"
    assert result['peak_rss_bytes'] < LIMIT_BYTES, (
        f"{utility} peak {result['peak_rss_bytes'] / 1024 ** 3:.2f} GB for {result['stays']} stays "
        f"({result['mb_per_stay']} MB per stay)")
