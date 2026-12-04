"""Find the synthetic 10k folder; shared by the baselines and the memory check."""
import os
import subprocess
from pathlib import Path

FOLDER_NAME = 'synth_clif_10k'


def _main_checkout() -> Path:
    # a worktree's `..` is not the main checkout's `..`; git knows where the main one is
    common = subprocess.run(['git', 'rev-parse', '--path-format=absolute', '--git-common-dir'],
                            capture_output=True, text=True, cwd=Path(__file__).parent, check=True).stdout.strip()
    return Path(common).parent


def synth_dir():
    """Absolute path of synth_clif_10k, or None when absent. Raises for any other folder
    name so site data can never end up in tracked JSON."""
    env = os.environ.get('CLIF_SYNTH_10K')
    path = Path(env).resolve() if env else (_main_checkout().parent / 'synthetic_clif' / FOLDER_NAME)
    if path.name != FOLDER_NAME:
        raise ValueError(f'CLIF_SYNTH_10K must point to a folder named {FOLDER_NAME}, got {path.name!r}')
    return path if path.is_dir() else None
