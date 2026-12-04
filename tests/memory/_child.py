"""Run one utility in this process and write peak RSS, wall time and stays to a JSON file.

Usage: python tests/memory/_child.py <ase|sofa_polars> <data_dir> <out.json>
The file is written even when the utility raises, so a crash still reports its peak.
"""
import json
import resource
import sys
import time
import warnings

import polars as pl

warnings.simplefilter('ignore')
name, data_dir, out_path = sys.argv[1:4]
hosp = pl.read_parquet(f'{data_dir}/clif_hospitalization.parquet',
                       columns=['hospitalization_id', 'admission_dttm', 'discharge_dttm'])
result = {'utility': name, 'stays': hosp.height, 'status': 'ok'}
start = time.time()
try:
    if name == 'ase':
        from clifpy.utils.ase import compute_ase
        compute_ase(hospitalization_ids=hosp['hospitalization_id'].to_list(), data_directory=data_dir,
                    filetype='parquet', timezone='UTC', verbose=False)
    else:
        from clifpy.utils.sofa_polars import compute_sofa_polars
        cohort = hosp.select('hospitalization_id', start_dttm='admission_dttm', end_dttm='discharge_dttm')
        compute_sofa_polars(data_dir, cohort, timezone='UTC')
except BaseException as e:  # report, then re-raise via the exit code
    result.update(status='error', error=type(e).__name__, message=str(e).split('\n')[0][:300])
result['wall_s'] = round(time.time() - start, 1)
peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
result['peak_rss_bytes'] = peak if sys.platform == 'darwin' else peak * 1024  # KB on Linux
result['mb_per_stay'] = round(result['peak_rss_bytes'] / 1e6 / result['stays'], 3)
with open(out_path, 'w') as f:
    json.dump(result, f, indent=1)
