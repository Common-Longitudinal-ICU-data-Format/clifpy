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

import hashlib
import logging
import math
import os
import platform
import re
import shutil
import socket
import tempfile
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterator, Mapping

import duckdb
import psutil

logger = logging.getLogger(__name__)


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

# the only Slurm variables compute_limits reads; others (SLURM_JWT, SLURM_JOB_USER) are secrets or names
_SLURM_VARS = ('SLURM_MEM_PER_NODE', 'SLURM_MEM_PER_CPU', 'SLURM_CPUS_PER_TASK', 'SLURM_CPUS_ON_NODE')


# floor for a job cap once this process's own memory is taken off it
_MIN_MEMORY_BYTES = 64 * 2**20


def _size_bytes(name: str, value: object) -> int:
    if not isinstance(value, str):
        return int(value)
    match = re.fullmatch(r'\s*([0-9]*\.?[0-9]+)\s*([A-Za-z]*)\s*', value)
    unit = match.group(2).lower() if match else None
    if unit not in _SIZE_UNITS:
        raise ValueError(f"{name} {value!r} is not a size like '8GB' or '16GiB'")
    return int(float(match.group(1)) * _SIZE_UNITS[unit])


def _read_text(path: Path) -> str | None:
    try:
        return path.read_text().strip()
    except OSError:
        return None


def _positive_int(text: str | None) -> int | None:
    """A whole number above 0, else None: 'max', '0', '64G' and junk all mean no limit from this source."""
    try:
        value = int(text)
    except (TypeError, ValueError):
        return None
    return value if value > 0 else None


def _cgroup_memory_max(folder: Path) -> int | None:
    return _positive_int(_read_text(folder / 'memory.max') or _read_text(folder / 'memory.limit_in_bytes'))


def _cgroup_cpu_quota(folder: Path) -> float | None:
    v2 = (_read_text(folder / 'cpu.max') or '').split()
    if len(v2) == 2:
        quota, period = _positive_int(v2[0]), _positive_int(v2[1])
    else:
        quota = _positive_int(_read_text(folder / 'cpu.cfs_quota_us'))
        period = _positive_int(_read_text(folder / 'cpu.cfs_period_us'))
    return quota / period if quota and period else None


def _cgroup_folders(root: Path, proc_cgroup: str) -> tuple[list[Path], list[Path]]:
    """This process's memory and CPU cgroup folders and all their parents up to the mount."""
    paths = {}
    # lines are 'id:controllers:path'; v2 has empty controllers, v1 e.g. 'memory' or 'cpu,cpuacct'
    for line in (_read_text(Path(proc_cgroup)) or '').splitlines():
        if line.count(':') < 2:
            continue
        _, controllers, path = line.split(':', 2)
        for name in controllers.split(','):
            paths[name] = path

    def chain(mount: Path, controller: str) -> list[Path]:
        leaf = mount / paths.get(controller, '/').lstrip('/')
        if not leaf.is_dir():
            leaf = mount  # container: the mount shows only the container's own cgroup
        return [leaf, *list(leaf.parents)[:len(leaf.relative_to(mount).parts)]]

    v2 = chain(root, '')
    # v1 mounts 'cpu' on every distro (a link to 'cpu,cpuacct'), whatever order /proc lists them in
    return v2 + chain(root / 'memory', 'memory'), v2 + chain(root / 'cpu', 'cpu')


@dataclass(frozen=True)
class MachineInfo:
    """What the process may use: available RAM, CPUs, cgroup limits and Slurm variables."""

    available_memory_bytes: int
    system: str
    cpu_count: int
    affinity_cpus: int | None = None
    cgroup_memory_max_bytes: int | None = None
    cgroup_cpu_quota: float | None = None
    environ: Mapping[str, str] = field(default_factory=dict)
    process_rss_bytes: int = 0

    @classmethod
    def detect(cls, cgroup_root: str = '/sys/fs/cgroup',
               environ: Mapping[str, str] | None = None,
               proc_cgroup: str = '/proc/self/cgroup') -> MachineInfo:
        """Read this machine's available RAM, CPUs, cgroup limits and Slurm variables.

        The cgroup limits are the smallest along this process's cgroup (named
        in ``proc_cgroup``) and its parents, v2 or v1. If ``proc_cgroup`` or
        the path it names is missing, the cgroup at ``cgroup_root`` is read
        (the container case). Missing or unreadable files mean no limit.
        ``environ`` defaults to ``os.environ``; only the Slurm memory and CPU
        variables are kept.
        """
        memory_folders, cpu_folders = _cgroup_folders(Path(cgroup_root), proc_cgroup)
        memory_limits = [m for m in map(_cgroup_memory_max, memory_folders) if m is not None]
        cpu_quotas = [q for q in map(_cgroup_cpu_quota, cpu_folders) if q is not None]
        affinity = getattr(os, 'sched_getaffinity', None)
        env = os.environ if environ is None else environ
        return cls(
            available_memory_bytes=psutil.virtual_memory().available,
            system=platform.system(),
            cpu_count=os.cpu_count() or 1,
            affinity_cpus=len(affinity(0)) if affinity else None,
            cgroup_memory_max_bytes=min(memory_limits, default=None),
            cgroup_cpu_quota=min(cpu_quotas, default=None),
            environ={k: env[k] for k in _SLURM_VARS if k in env},
            process_rss_bytes=psutil.Process().memory_info().rss,
        )


@dataclass(frozen=True)
class SessionLimits:
    """Memory, threads and spill disk cap (bytes; None = half the free disk) for one DuckDB session."""

    memory_limit_bytes: int
    threads: int
    max_temp_directory_size_bytes: int | None = None


def compute_limits(machine: MachineInfo, override: Mapping[str, object] | None = None) -> SessionLimits:
    """Pick memory and threads for a session on ``machine``.

    Memory is half (Windows) or 70 % (elsewhere) of the smallest of available
    RAM, the cgroup limit and the Slurm limit. The cgroup and Slurm limits
    count what this process already holds (``process_rss_bytes``), so that is
    subtracted from them first. A cgroup or Slurm value that is not a whole
    number above 0 is no limit. Threads are the fewest CPUs
    allowed by the CPU count, affinity, ``SLURM_CPUS_PER_TASK`` and the cgroup
    quota. ``override`` wins over both: ``memory_limit`` and
    ``max_temp_directory_size`` as bytes or a DuckDB size string such as
    '8GB', and ``threads``.
    """
    override = dict(override or {})
    unknown = set(override) - {'memory_limit', 'threads', 'max_temp_directory_size'}
    if unknown:
        raise ValueError(f"unknown resource settings: {sorted(unknown)}; "
                         "use memory_limit, threads, max_temp_directory_size")
    env = machine.environ

    job_caps = [machine.cgroup_memory_max_bytes]
    # Slurm reports memory in MB, meaning MiB; 0 means the whole node, so no cap
    mem_per_node = _positive_int(env.get('SLURM_MEM_PER_NODE'))
    mem_per_cpu = _positive_int(env.get('SLURM_MEM_PER_CPU'))
    slurm_cpus_per_task = _positive_int(env.get('SLURM_CPUS_PER_TASK'))
    if mem_per_node:
        job_caps.append(mem_per_node * 2**20)
    elif mem_per_cpu:
        slurm_cpus = slurm_cpus_per_task or _positive_int(env.get('SLURM_CPUS_ON_NODE')) or 1
        job_caps.append(mem_per_cpu * slurm_cpus * 2**20)
    # a job cap also counts what this process already holds; available RAM already leaves it out
    caps = [machine.available_memory_bytes,
            *(max(c - machine.process_rss_bytes, _MIN_MEMORY_BYTES) for c in job_caps if c is not None)]
    fraction = 0.5 if machine.system == 'Windows' else 0.7
    memory = int(fraction * min(caps))

    cpus = [machine.cpu_count, machine.affinity_cpus]
    if slurm_cpus_per_task:
        cpus.append(slurm_cpus_per_task)
    if machine.cgroup_cpu_quota is not None:
        cpus.append(math.ceil(machine.cgroup_cpu_quota))
    threads = max(1, min(c for c in cpus if c is not None))

    spill_cap = None
    if 'memory_limit' in override:
        memory = _size_bytes('memory_limit', override['memory_limit'])
    if 'threads' in override:
        threads = int(override['threads'])
    if 'max_temp_directory_size' in override:
        spill_cap = _size_bytes('max_temp_directory_size', override['max_temp_directory_size'])
    if memory <= 0 or threads < 1 or (spill_cap is not None and spill_cap <= 0):
        raise ValueError(f"memory_limit and max_temp_directory_size must be > 0 and threads >= 1, "
                         f"got {memory} bytes, {spill_cap} bytes, {threads}")
    return SessionLimits(memory_limit_bytes=memory, threads=threads, max_temp_directory_size_bytes=spill_cap)


def stays_per_batch(memory_limit_bytes: int, mb_per_stay: float) -> int:
    """Stays per batch that fit in ``memory_limit_bytes`` at ``mb_per_stay`` MB (10**6 bytes) each."""
    if mb_per_stay <= 0:
        raise ValueError(f"mb_per_stay must be > 0, got {mb_per_stay}")
    # half the limit: mb_per_stay is measured peak growth; the other half is DuckDB's buffers, reads and output
    return max(1, int(0.5 * memory_limit_bytes / (mb_per_stay * 10**6)))


def _remove_folder(folder: str | Path) -> None:
    # a few tries: Windows can hold a file lock for a moment after DuckDB closes it
    for attempt in range(3):
        try:
            shutil.rmtree(folder)
            return
        except FileNotFoundError:
            return
        except OSError:
            if attempt < 2:
                time.sleep(0.2)
    # name only: the full path names the user and site
    logger.warning("Could not delete DuckDB spill folder %s in the output directory; it may hold patient "
                   "rows. Delete it by hand; the next session on this machine removes it once this "
                   "process has ended.", Path(folder).name)


def _pid_namespace() -> str:
    try:
        return os.readlink('/proc/self/ns/pid')
    except (OSError, AttributeError):
        return ''  # not Linux


def _host_hash(hostname: str, pid_namespace: str) -> str:
    # a hash, not the hostname: it can name the institution, and sanitized names could clash.
    # The pid namespace is in it because two containers can share a hostname but not see each other's pids.
    return hashlib.sha256(f'{hostname}\n{pid_namespace}'.encode()).hexdigest()[:8]


def _process_is_gone(pid: int, started: int) -> bool:
    """True when no process ``pid`` that started at ``started`` (epoch seconds) is running."""
    try:
        # 2 s slack: the start time is rebuilt from the boot time on Linux, which clock corrections move.
        # A container restarts with the same pids, so the pid alone says nothing.
        return abs(int(psutil.Process(pid).create_time()) - started) > 2
    except psutil.NoSuchProcess:
        return True
    except psutil.Error:
        return False  # cannot tell: keep the folder


def _remove_stale_spill_folders(parent: Path, host: str) -> None:
    """Delete spill folders that killed runs on this host left behind; count other hosts' folders."""
    prefix = f'duckdb_spill_{host}_'
    others = 0
    for folder in parent.glob('duckdb_spill_*'):
        if folder.is_symlink() or not folder.is_dir():
            continue
        if not folder.name.startswith(prefix):
            others += 1
            continue
        pid, started = (folder.name[len(prefix):].split('_', 2) + [''])[:2]
        if pid.isdigit() and started.isdigit() and _process_is_gone(int(pid), int(started)):
            _remove_folder(folder)
    if others:
        # a count only: names and paths stay out of the log
        logger.warning("%d DuckDB spill folder(s) from other machines or containers are in the output "
                       "directory. They are not deleted here; if no run is using them they may hold "
                       "patient rows and should be deleted by hand.", others)


@contextmanager
def duckdb_session(limits: SessionLimits | None = None,
                   temp_directory: str | None = None,
                   output_directory: str | None = None,
                   time_zone: str = 'UTC') -> Iterator[duckdb.DuckDBPyConnection]:
    """Open a private DuckDB connection with memory, threads, spill folder and time zone set.

    Never touches the global connection. Spill files hold patient rows.
    Without ``temp_directory`` it spills to a new private folder
    ``duckdb_spill_<host hash>_<pid>_<start time>_<random>`` under ``output_directory``
    (default ``output/`` in the working directory), with a ``.gitignore``,
    and deletes it on exit, also when the body raises. Folders that killed
    runs on this host left there are deleted when a session starts; other
    hosts' folders are only counted in a warning. A
    ``temp_directory`` the caller passes is used as given and never deleted.
    Spill may use half the free disk unless ``limits`` sets
    ``max_temp_directory_size_bytes``. ``time_zone`` (default UTC; pass the
    site's) fixes day boundaries whatever the machine's zone.

    The connection is not thread-safe: give each thread its own
    ``con.cursor()``. Nothing lazy (relations, record-batch readers) may
    leave the ``with`` block; collect or write results inside it.

    Examples
    --------
    >>> with duckdb_session(output_directory='output') as con:  # doctest: +SKIP
    ...     n = con.read_parquet('clif_labs.parquet').count('*').fetchone()
    """
    if limits is None:
        limits = compute_limits(MachineInfo.detect())
    host = _host_hash(socket.gethostname(), _pid_namespace())
    created = None
    con = None
    try:
        try:
            if temp_directory is None:
                parent = Path(output_directory) if output_directory is not None else Path.cwd() / 'output'
                parent.mkdir(parents=True, exist_ok=True)
                created = temp_directory = tempfile.mkdtemp(
                    prefix=f'duckdb_spill_{host}_{os.getpid()}_{int(psutil.Process().create_time())}_', dir=parent)
            else:
                Path(temp_directory).mkdir(parents=True, exist_ok=True)
        except OSError as err:
            raise type(err)(
                f"Cannot create the DuckDB spill folder ({err}). Pass output_directory= (a writable "
                "folder; default ./output) or temp_directory= (a writable folder, used as given) "
                "to duckdb_session."
            ) from err
        if created is not None:
            Path(created, '.gitignore').write_text('*\n')
            _remove_stale_spill_folders(Path(created).parent, host)
        spill_cap = limits.max_temp_directory_size_bytes
        if spill_cap is None:
            spill_cap = shutil.disk_usage(temp_directory).free // 2  # as from_system
        con = duckdb.connect(config={
            'memory_limit': f'{limits.memory_limit_bytes}B',
            'threads': limits.threads,
            'temp_directory': str(temp_directory),
            'max_temp_directory_size': f'{spill_cap}B',
            'preserve_insertion_order': False,
            'TimeZone': time_zone,
        })
        yield con
    finally:
        try:
            if con is not None:
                con.close()
        finally:
            if created is not None:
                _remove_folder(created)
