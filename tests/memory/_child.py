"""Run one utility in this process and write peak RSS, wall time and stays to a JSON file.

Usage: python tests/memory/_child.py <ase|sofa_polars> <data_dir> <out.json>
The file is written even when the utility raises or the data is not CLIF 2.1; the exit code is then 1.
"""
import json
import resource
import sys
import time
import warnings
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))  # the repo root, for tests.baselines
from tests.baselines.synth import ASE_TABLES, SOFA_TABLES, check_conforming  # noqa: E402

warnings.simplefilter('ignore')
name, data_dir, out_path = sys.argv[1:4]


def rss_bytes():
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak if sys.platform == 'darwin' else peak * 1024  # KB on Linux


result = {'utility': name, 'stays': None, 'status': 'ok'}
start = time.time()
try:
    check_conforming(Path(data_dir), ASE_TABLES if name == 'ase' else SOFA_TABLES)
    if name == 'ase':
        from clifpy.utils.ase import compute_ase
    else:
        from clifpy.utils.sofa_polars import compute_sofa_polars
    hosp = pl.read_parquet(f'{data_dir}/clif_hospitalization.parquet',
                           columns=['hospitalization_id', 'admission_dttm', 'discharge_dttm'])
    result.update(stays=hosp.height, baseline_rss_bytes=rss_bytes())
    start = time.time()
    if name == 'ase':
        compute_ase(hospitalization_ids=hosp['hospitalization_id'].to_list(), data_directory=data_dir,
                    filetype='parquet', timezone='UTC', verbose=False)
    else:
        cohort = hosp.select('hospitalization_id', start_dttm='admission_dttm', end_dttm='discharge_dttm')
        compute_sofa_polars(data_dir, cohort, timezone='UTC')
except Exception as e:  # the result file records the failure; the exit code re-raises it
    result.update(status='error', error=type(e).__name__, message=str(e).split('\n')[0][:600])
result['wall_s'] = round(time.time() - start, 1)
result['peak_rss_bytes'] = rss_bytes()
if 'baseline_rss_bytes' in result:
    result['delta_bytes'] = result['peak_rss_bytes'] - result['baseline_rss_bytes']
result['mb_per_stay'] = (round(result['delta_bytes'] / 1e6 / result['stays'], 3)
                         if result['status'] == 'ok' else None)
with open(out_path, 'w', encoding='utf-8', newline='\n') as f:
    json.dump(result, f, indent=1)
sys.exit(0 if result['status'] == 'ok' else 1)
