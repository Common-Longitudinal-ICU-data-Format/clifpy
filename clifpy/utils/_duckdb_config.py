"""DuckDB resource configuration for compute-heavy pipelines.

Provides DuckDBResourceConfig — a shared config class that bundles
memory, disk, and batching settings. Reusable across calculate_sofa2(),
create_wide_dataset(), convert_wide_to_hourly(), and future utils.

Also provides the shared session (contract 4.2): ``MachineInfo`` describes
the machine, ``compute_limits`` turns it into ``SessionLimits``,
``stays_per_batch`` sizes batches, and ``duckdb_session`` opens a private,
limited DuckDB connection with its own spill folder.
"""
from __future__ import annotations

import math
import os
import platform
import re
import shutil
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterator, Mapping

import duckdb
import psutil


@dataclass
class DuckDBResourceConfig:
    """DuckDB resource limits for compute-heavy pipelines.

    When all fields are None (the default), DuckDB uses system defaults
    (~80% of RAM, unlimited temp, all cores). Zero-config users
    experience zero change — no artificial constraints imposed.

    Attributes
    ----------
    memory_limit : str, optional
        DuckDB memory limit (e.g., '8GB'). Spills to disk when exceeded.
        Default: None (DuckDB uses ~80% of system RAM).
    temp_directory : str, optional
        Directory for DuckDB spill files.
        Default: None (DuckDB uses '.tmp' in current working directory).
    max_temp_directory_size : str, optional
        Max disk space for spill files (e.g., '10GB'). When exceeded,
        DuckDB raises an error instead of filling the disk.
        Default: None (unlimited).
    batch_size : int, optional
        Process cohort in chunks of this size to reduce peak memory.
        Each batch reloads CLIF tables (I/O cost) but limits intermediate
        result size. Default: None (process all at once).
    threads : int, optional
        Number of threads for DuckDB parallel execution.
        Default: None (DuckDB uses all logical cores).
    """

    memory_limit: str | None = None
    temp_directory: str | None = None
    max_temp_directory_size: str | None = None
    batch_size: int | None = None
    threads: int | None = None

    @classmethod
    def from_system(cls, memory_fraction: float | None = None) -> DuckDBResourceConfig:
        """Create a config based on detected system resources.

        Uses psutil to detect available RAM and disk, then sets
        conservative limits. On Windows, applies more aggressive
        defaults: physical cores only (avoids hyperthreading overhead),
        lower memory fraction (50% vs 70%), and system temp directory
        (avoids antivirus-scanned CWD).

        Parameters
        ----------
        memory_fraction : float, optional
            Fraction of available RAM to allocate to DuckDB.
            Default: 0.5 on Windows, 0.7 on macOS/Linux.

        Returns
        -------
        DuckDBResourceConfig

        Examples
        --------
        >>> config = DuckDBResourceConfig.from_system()
        >>> print(config.summary())
        memory_limit:             12GB
        temp_directory:            system default (.tmp in CWD)
        max_temp_directory_size:   50GB
        batch_size:               disabled (all at once)
        threads:                  system default (all logical cores)
        """
        import platform
        import tempfile

        import psutil

        is_windows = platform.system() == 'Windows'

        if memory_fraction is None:
            memory_fraction = 0.5 if is_windows else 0.7

        mem = psutil.virtual_memory()
        available_gb = mem.available / (1024**3)
        limit_gb = int(available_gb * memory_fraction)

        # Detect disk space for temp directory
        disk = shutil.disk_usage(Path.home())
        disk_free_gb = int(disk.free / (1024**3) * 0.5)  # use 50% of free disk

        # Windows: physical cores only (hyperthreading + antivirus = context-switch overhead)
        threads = None
        if is_windows:
            threads = psutil.cpu_count(logical=False)
            if threads is None:
                threads = psutil.cpu_count(logical=True) or 4

        # Windows: use system temp dir (avoids antivirus-scanned CWD .tmp)
        temp_directory = tempfile.gettempdir() if is_windows else None

        return cls(
            memory_limit=f'{max(1, limit_gb)}GB',
            max_temp_directory_size=f'{max(1, disk_free_gb)}GB',
            threads=threads,
            temp_directory=temp_directory,
        )

    def summary(self) -> str:
        """Return a human-readable summary of this config."""
        lines = [
            f"memory_limit:             {self.memory_limit or 'system default (~80% RAM)'}",
            f"temp_directory:            {self.temp_directory or 'system default (.tmp in CWD)'}",
            f"max_temp_directory_size:   {self.max_temp_directory_size or 'unlimited'}",
            f"batch_size:               {self.batch_size or 'disabled (all at once)'}",
            f"threads:                  {self.threads or 'system default (all logical cores)'}",
        ]
        return '\n'.join(lines)


# =============================================================================
# Shared session (contract 4.2)
# =============================================================================

# DuckDB's convention: KB/MB/GB/TB are powers of 1000, KiB/MiB/GiB/TiB of 1024.
_SIZE_UNITS = {
    '': 1, 'b': 1, 'bytes': 1,
    'kb': 10**3, 'mb': 10**6, 'gb': 10**9, 'tb': 10**12,
    'kib': 2**10, 'mib': 2**20, 'gib': 2**30, 'tib': 2**40,
}


def _parse_size(value: str) -> int:
    match = re.fullmatch(r'\s*([0-9]*\.?[0-9]+)\s*([A-Za-z]*)\s*', value)
    unit = match.group(2).lower() if match else None
    if unit not in _SIZE_UNITS:
        raise ValueError(f"memory_limit {value!r} is not a size like '8GB' or '16GiB'")
    return int(float(match.group(1)) * _SIZE_UNITS[unit])


def _read_text(path: Path) -> str | None:
    try:
        return path.read_text().strip()
    except OSError:
        return None


@dataclass(frozen=True)
class MachineInfo:
    """What the process may use: RAM, CPUs, cgroup limits and Slurm variables."""

    total_memory_bytes: int
    system: str
    cpu_count: int
    affinity_cpus: int | None = None
    cgroup_memory_max_bytes: int | None = None
    cgroup_cpu_quota: float | None = None
    environ: Mapping[str, str] = field(default_factory=dict)

    @classmethod
    def detect(cls, cgroup_root: str = '/sys/fs/cgroup',
               environ: Mapping[str, str] | None = None) -> MachineInfo:
        """Read this machine's RAM, CPUs, cgroup limits and Slurm variables.

        Missing or unreadable cgroup files mean no limit. ``environ``
        defaults to ``os.environ``; only ``SLURM_*`` variables are kept.
        """
        root = Path(cgroup_root)
        # shortcut: reads the cgroup at the mount root, which is what a container sees;
        # a nested cgroup on a bare host is not resolved (Slurm jobs are covered by SLURM_*).
        mem_text = _read_text(root / 'memory.max') or _read_text(root / 'memory' / 'memory.limit_in_bytes')
        cpu_parts = (_read_text(root / 'cpu.max') or '').split()
        affinity = getattr(os, 'sched_getaffinity', None)
        env = os.environ if environ is None else environ
        return cls(
            total_memory_bytes=psutil.virtual_memory().total,
            system=platform.system(),
            cpu_count=os.cpu_count() or 1,
            affinity_cpus=len(affinity(0)) if affinity else None,
            cgroup_memory_max_bytes=int(mem_text) if mem_text and mem_text != 'max' else None,
            cgroup_cpu_quota=(int(cpu_parts[0]) / int(cpu_parts[1])
                              if len(cpu_parts) == 2 and cpu_parts[0] != 'max' else None),
            # only Slurm's variables, so a logged MachineInfo never shows other secrets
            environ={k: v for k, v in env.items() if k.startswith('SLURM_')},
        )


@dataclass(frozen=True)
class SessionLimits:
    """Memory (bytes) and threads for one DuckDB session."""

    memory_limit_bytes: int
    threads: int


def compute_limits(machine: MachineInfo, override: Mapping[str, object] | None = None) -> SessionLimits:
    """Pick memory and threads for a session on ``machine``.

    Memory is half (Windows) or 70 % (elsewhere) of the smallest of RAM, the
    cgroup limit and the Slurm limit. Threads are the fewest CPUs allowed by
    the CPU count, affinity, ``SLURM_CPUS_PER_TASK`` and the cgroup quota.
    ``override`` (``memory_limit`` as bytes or a DuckDB size string such as
    '8GB', and/or ``threads``) wins over both.
    """
    override = dict(override or {})
    unknown = set(override) - {'memory_limit', 'threads'}
    if unknown:
        raise ValueError(f"unknown resource settings: {sorted(unknown)}; use memory_limit, threads")
    env = machine.environ

    caps = [machine.total_memory_bytes, machine.cgroup_memory_max_bytes]
    # Slurm reports memory in MB, meaning MiB; 0 means the whole node, so no cap
    mem_per_node = int(env.get('SLURM_MEM_PER_NODE') or 0)
    mem_per_cpu = int(env.get('SLURM_MEM_PER_CPU') or 0)
    if mem_per_node:
        caps.append(mem_per_node * 2**20)
    elif mem_per_cpu:
        slurm_cpus = env.get('SLURM_CPUS_PER_TASK') or env.get('SLURM_CPUS_ON_NODE') or 1
        caps.append(mem_per_cpu * int(slurm_cpus) * 2**20)
    fraction = 0.5 if machine.system == 'Windows' else 0.7
    memory = int(fraction * min(c for c in caps if c is not None))

    cpus = [machine.cpu_count, machine.affinity_cpus]
    if env.get('SLURM_CPUS_PER_TASK'):
        cpus.append(int(env['SLURM_CPUS_PER_TASK']))
    if machine.cgroup_cpu_quota is not None:
        cpus.append(math.ceil(machine.cgroup_cpu_quota))
    threads = max(1, min(c for c in cpus if c is not None))

    if 'memory_limit' in override:
        value = override['memory_limit']
        memory = _parse_size(value) if isinstance(value, str) else int(value)
    if 'threads' in override:
        threads = int(override['threads'])
    if memory <= 0 or threads < 1:
        raise ValueError(f"memory_limit must be > 0 and threads >= 1, got {memory} bytes, {threads}")
    return SessionLimits(memory_limit_bytes=memory, threads=threads)


def stays_per_batch(memory_limit_bytes: int, mb_per_stay: float) -> int:
    """Stays per batch that fit in ``memory_limit_bytes`` at ``mb_per_stay`` MB (10**6 bytes) each."""
    # half the limit: mb_per_stay is measured peak growth; the other half is DuckDB's buffers, reads and output
    return max(1, int(0.5 * memory_limit_bytes / (mb_per_stay * 10**6)))


@contextmanager
def duckdb_session(limits: SessionLimits | None = None,
                   temp_directory: str | None = None) -> Iterator[duckdb.DuckDBPyConnection]:
    """Open a private DuckDB connection with memory, threads and spill folder set.

    Never touches the global connection. Without ``temp_directory`` it spills
    to a new folder under ``output/`` in the working directory (spill files
    hold patient rows) and deletes that folder on exit, also when the body
    raises. A folder the caller passes is never deleted.

    Examples
    --------
    >>> with duckdb_session() as con:  # doctest: +SKIP
    ...     rel = con.read_parquet('clif_labs.parquet')
    """
    if limits is None:
        limits = compute_limits(MachineInfo.detect())
    created = None
    con = None
    try:
        if temp_directory is None:
            output = Path.cwd() / 'output'
            output.mkdir(exist_ok=True)
            created = tempfile.mkdtemp(prefix='duckdb_spill_', dir=output)
            temp_directory = created
        con = duckdb.connect(config={
            'memory_limit': f'{limits.memory_limit_bytes}B',
            'threads': limits.threads,
            'temp_directory': str(temp_directory),
            'preserve_insertion_order': False,
        })
        yield con
    finally:
        if con is not None:
            con.close()
        if created is not None:
            shutil.rmtree(created)
