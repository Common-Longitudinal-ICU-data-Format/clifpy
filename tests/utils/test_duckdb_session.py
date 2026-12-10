"""Shared DuckDB session (card C-06, contract 4.2): limits, batching, lifecycle.

Machines are faked; no real hardware is read except in one positivity check.
Rounding assumed for memory: int(fraction * base_bytes); tests allow 1 byte slack.
"""
import logging
import os
import shutil
import socket
import stat
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import duckdb
import psutil
import pytest

from clifpy.utils._duckdb_config import (
    MachineInfo,
    _host_hash,
    _pid_namespace,
    compute_limits,
    duckdb_session,
    stays_per_batch,
)

GiB = 1024**3


def machine(avail_gib=64, system="Linux", cpus=8, affinity=None, cg_mem=None,
            cg_cpu=None, environ=None, rss=0):
    return MachineInfo(
        available_memory_bytes=avail_gib * GiB, system=system, cpu_count=cpus,
        affinity_cpus=affinity, cgroup_memory_max_bytes=cg_mem,
        cgroup_cpu_quota=cg_cpu, environ=environ or {}, process_rss_bytes=rss,
    )


def close_to(actual, expected):
    assert abs(actual - int(expected)) <= 1, (actual, expected)


# --- 1. memory limits on faked machines (Q4 b) ---------------------------

@pytest.mark.parametrize("m, expected", [
    (machine(500, cg_mem=64 * GiB, rss=4 * GiB), 0.7 * 60 * GiB),  # cgroup cap minus what we hold
    (machine(500, environ={"SLURM_MEM_PER_NODE": "65536"}, rss=4 * GiB), 0.7 * 60 * GiB),
    (machine(32, rss=4 * GiB), 0.7 * 32 * GiB),  # available RAM already leaves it out
    (machine(500, cg_mem=1 * GiB, rss=4 * GiB), 0.7 * 64 * 2**20),  # floor, never 0 or less
])
def test_memory_cap_counts_what_the_process_already_holds(m, expected):
    close_to(compute_limits(m).memory_limit_bytes, expected)


@pytest.mark.parametrize("environ", [
    {"SLURM_MEM_PER_NODE": "64G"},
    {"SLURM_MEM_PER_CPU": "4G", "SLURM_CPUS_PER_TASK": "four"},
    {"SLURM_MEM_PER_NODE": "", "SLURM_CPUS_PER_TASK": "-2", "SLURM_CPUS_ON_NODE": "x"},
])
def test_malformed_slurm_values_mean_no_limit(environ):
    limits = compute_limits(machine(32, cpus=8, environ=environ))
    close_to(limits.memory_limit_bytes, 0.7 * 32 * GiB)
    assert limits.threads == 8


def test_malformed_slurm_cpus_still_uses_mem_per_cpu():
    m = machine(500, environ={"SLURM_MEM_PER_CPU": "4096", "SLURM_CPUS_PER_TASK": "x", "SLURM_CPUS_ON_NODE": "4"})
    close_to(compute_limits(m).memory_limit_bytes, 0.7 * 16 * GiB)


@pytest.mark.parametrize("files", [
    {"memory.max": "0", "cpu.max": "max 100000"},
    {"memory.max": "64G", "cpu.max": "200000 0"},
    {"memory.max": "junk\n", "cpu.max": "a b"},
    {"memory.limit_in_bytes": "-1", "cpu.cfs_quota_us": "x", "cpu.cfs_period_us": "100000"},
])
def test_malformed_cgroup_files_mean_no_limit(tmp_path, files):
    for name, text in files.items():
        (tmp_path / name).write_text(text)
    proc = tmp_path / "proc_cgroup"
    proc.write_text("garbage\n0::/\n12:memory\n")
    m = MachineInfo.detect(cgroup_root=str(tmp_path), environ={}, proc_cgroup=str(proc))
    assert m.cgroup_memory_max_bytes is None and m.cgroup_cpu_quota is None
    assert m.process_rss_bytes > 0

@pytest.mark.parametrize("m, expected", [
    (machine(32, "Windows"), 0.5 * 32 * GiB),  # Windows takes half
    (machine(500), 0.7 * 500 * GiB),  # elsewhere 70 %
    (machine(500, environ={"SLURM_MEM_PER_NODE": "65536"}), 0.7 * 64 * GiB),  # MB
    (machine(500, environ={"SLURM_MEM_PER_CPU": "4096", "SLURM_CPUS_PER_TASK": "8"}),
     0.7 * 32 * GiB),
    (machine(128, cg_mem=8 * GiB), 0.7 * 8 * GiB),  # cgroup below RAM wins
    (machine(128, cg_mem=None), 0.7 * 128 * GiB),  # cgroup 'max' = no limit
    (machine(64, cg_mem=500 * GiB), 0.7 * 64 * GiB),  # limit above RAM ignored
])
def test_memory_limit_share_of_smaller_limit(m, expected):
    close_to(compute_limits(m).memory_limit_bytes, expected)


def test_slurm_mem_per_cpu_uses_cpus_on_node_when_no_per_task():
    m = machine(500, environ={"SLURM_MEM_PER_CPU": "4096", "SLURM_CPUS_ON_NODE": "4"})
    close_to(compute_limits(m).memory_limit_bytes, 0.7 * 16 * GiB)


def test_override_memory_wins_bytes_and_string():
    m = machine(500, environ={"SLURM_MEM_PER_NODE": "65536"})
    assert compute_limits(m, {"memory_limit": 3 * GiB}).memory_limit_bytes == 3 * GiB
    # DuckDB convention: GB = 10**9 bytes
    assert compute_limits(m, {"memory_limit": "8GB"}).memory_limit_bytes == 8 * 10**9


# --- 2. threads ----------------------------------------------------------

@pytest.mark.parametrize("m, expected", [
    (machine(cpus=64, affinity=8), 8),
    (machine(cpus=64, environ={"SLURM_CPUS_PER_TASK": "4"}), 4),
    (machine(cpus=64, cg_cpu=2.0), 2),
    (machine(cpus=64, cg_cpu=1.5), 2),  # ceil of the quota
    (machine(cpus=16), 16),
    (machine(cpus=64, affinity=8, cg_cpu=2.0, environ={"SLURM_CPUS_PER_TASK": "4"}), 2),
    (machine(cpus=64, cg_cpu=0.2), 1),  # never below 1
])
def test_threads_follow_allowed_cpus(m, expected):
    assert compute_limits(m).threads == expected


def test_override_threads_wins():
    m = machine(cpus=64, affinity=8)
    assert compute_limits(m, {"threads": 3}).threads == 3
    assert compute_limits(m, {"threads": 32}).threads == 32  # even above the allowed CPUs


# --- 3. detect ------------------------------------------------------------

def test_detect_cgroup_v2(tmp_path):
    (tmp_path / "memory.max").write_text("8589934592\n")
    (tmp_path / "cpu.max").write_text("200000 100000\n")
    m = MachineInfo.detect(cgroup_root=str(tmp_path), environ={"SLURM_CPUS_PER_TASK": "4"})
    assert m.cgroup_memory_max_bytes == 8589934592
    assert m.cgroup_cpu_quota == 2.0
    assert m.environ["SLURM_CPUS_PER_TASK"] == "4"


def test_detect_cgroup_v2_max_means_no_limit(tmp_path):
    (tmp_path / "memory.max").write_text("max\n")
    (tmp_path / "cpu.max").write_text("max 100000\n")
    m = MachineInfo.detect(cgroup_root=str(tmp_path), environ={})
    assert m.cgroup_memory_max_bytes is None
    assert m.cgroup_cpu_quota is None


def test_detect_cgroup_v1(tmp_path):
    (tmp_path / "memory").mkdir()
    (tmp_path / "memory" / "memory.limit_in_bytes").write_text("4294967296\n")
    m = MachineInfo.detect(cgroup_root=str(tmp_path), environ={})
    assert m.cgroup_memory_max_bytes == 4294967296


def test_detect_without_cgroup_files(tmp_path):
    m = MachineInfo.detect(cgroup_root=str(tmp_path), environ={})
    assert m.cgroup_memory_max_bytes is None and m.cgroup_cpu_quota is None


def test_detect_uses_available_not_total_ram(monkeypatch):
    # contract 4.2: "available RAM"
    monkeypatch.setattr(psutil, "virtual_memory",
                        lambda: SimpleNamespace(total=500 * GiB, available=100 * GiB))
    assert MachineInfo.detect(environ={}).available_memory_bytes == 100 * GiB


def write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def test_detect_cgroup_v2_limit_on_a_parent(tmp_path):
    # a Slurm job or systemd slice: the limit sits on a parent of the process's own cgroup
    root = tmp_path / "cg"
    proc = tmp_path / "proc_cgroup"
    proc.write_text("0::/system.slice/job_42/step_0\n")
    write(root / "system.slice" / "job_42" / "memory.max", str(4 * GiB))
    write(root / "system.slice" / "job_42" / "cpu.max", "300000 100000")
    write(root / "system.slice" / "job_42" / "step_0" / "memory.max", "max")
    write(root / "system.slice" / "job_42" / "step_0" / "cpu.max", "max 100000")
    write(root / "system.slice" / "memory.max", str(16 * GiB))
    write(root / "other" / "memory.max", str(1 * GiB))  # not on our path
    m = MachineInfo.detect(cgroup_root=str(root), environ={}, proc_cgroup=str(proc))
    assert m.cgroup_memory_max_bytes == 4 * GiB
    assert m.cgroup_cpu_quota == 3.0


def test_detect_cgroup_v1_limit_on_a_parent(tmp_path):
    root = tmp_path / "cg"
    proc = tmp_path / "proc_cgroup"
    proc.write_text(
        "12:memory:/slurm/uid_1/job_2\n"
        "4:cpu,cpuacct:/slurm/uid_1/job_2\n"
        "1:name=systemd:/user.slice\n"
    )
    write(root / "memory" / "slurm" / "uid_1" / "job_2" / "memory.limit_in_bytes",
          "9223372036854771712")  # v1's "no limit"
    write(root / "memory" / "slurm" / "uid_1" / "memory.limit_in_bytes", str(8 * GiB))
    write(root / "cpu" / "slurm" / "uid_1" / "job_2" / "cpu.cfs_quota_us", "200000")
    write(root / "cpu" / "slurm" / "uid_1" / "job_2" / "cpu.cfs_period_us", "100000")
    write(root / "cpu" / "slurm" / "cpu.cfs_quota_us", "-1")  # -1 = no quota
    write(root / "cpu" / "slurm" / "cpu.cfs_period_us", "100000")
    m = MachineInfo.detect(cgroup_root=str(root), environ={}, proc_cgroup=str(proc))
    assert m.cgroup_memory_max_bytes == 8 * GiB
    assert m.cgroup_cpu_quota == 2.0


def test_detect_missing_proc_file_reads_the_root(tmp_path):
    write(tmp_path / "memory.max", str(2 * GiB))
    write(tmp_path / "cpu.max", "100000 100000")
    m = MachineInfo.detect(cgroup_root=str(tmp_path), environ={},
                           proc_cgroup=str(tmp_path / "missing"))
    assert m.cgroup_memory_max_bytes == 2 * GiB
    assert m.cgroup_cpu_quota == 1.0


def test_detect_path_missing_under_root_reads_the_root(tmp_path):
    # container: /proc/self/cgroup names the host's path, the mount shows only our own cgroup
    root = tmp_path / "cg"
    proc = tmp_path / "proc_cgroup"
    proc.write_text("0::/docker/abc123\n")
    write(root / "memory.max", str(3 * GiB))
    m = MachineInfo.detect(cgroup_root=str(root), environ={}, proc_cgroup=str(proc))
    assert m.cgroup_memory_max_bytes == 3 * GiB


def test_detect_keeps_only_slurm_resource_variables(tmp_path):
    env = {"SLURM_JWT": "secret", "SLURM_JOB_USER": "someone", "HOME": "/home/x",
           "SLURM_MEM_PER_NODE": "65536", "SLURM_MEM_PER_CPU": "4096",
           "SLURM_CPUS_PER_TASK": "4", "SLURM_CPUS_ON_NODE": "8"}
    m = MachineInfo.detect(cgroup_root=str(tmp_path), environ=env)
    assert dict(m.environ) == {"SLURM_MEM_PER_NODE": "65536", "SLURM_MEM_PER_CPU": "4096",
                               "SLURM_CPUS_PER_TASK": "4", "SLURM_CPUS_ON_NODE": "8"}


def test_detect_real_machine_is_positive():
    m = MachineInfo.detect()
    assert m.available_memory_bytes > 0 and m.cpu_count >= 1
    assert m.system in {"Windows", "Linux", "Darwin"}
    limits = compute_limits(m)
    assert limits.memory_limit_bytes > 0 and limits.threads >= 1


# --- 4. batch size --------------------------------------------------------

@pytest.mark.parametrize("mb", [0.348, 0.164])  # C-01: SOFA-97, ASE
def test_stays_per_batch_grows_with_memory_shrinks_with_cost(mb):
    sizes = [stays_per_batch(g * GiB, mb) for g in (1, 4, 16, 64)]
    assert all(isinstance(s, int) and s >= 1 for s in sizes)
    assert sizes == sorted(sizes) and sizes[0] < sizes[-1]
    assert stays_per_batch(8 * GiB, mb) > stays_per_batch(8 * GiB, mb * 4)


def test_stays_per_batch_at_least_one_when_memory_tiny():
    assert stays_per_batch(1024, 500.0) == 1


def test_stays_per_batch_cheaper_stay_means_bigger_batch():
    assert stays_per_batch(8 * GiB, 0.164) > stays_per_batch(8 * GiB, 0.348)


@pytest.mark.parametrize("mb", [0, 0.0, -0.348])
def test_stays_per_batch_rejects_non_positive_cost(mb):
    with pytest.raises(ValueError, match="mb_per_stay"):
        stays_per_batch(8 * GiB, mb)


# --- 5. session lifecycle -------------------------------------------------

def setting(con, name):
    return con.execute(f"SELECT current_setting('{name}')").fetchone()[0]


def test_session_applies_settings_on_private_connection(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    limits = compute_limits(machine(), {"memory_limit": 1 * GiB, "threads": 2})
    before = duckdb.sql("SELECT current_setting('threads')").fetchone()[0]
    with duckdb_session(limits) as con:
        assert isinstance(con, duckdb.DuckDBPyConnection)
        assert con is not duckdb.default_connection and con is not duckdb.default_connection()
        assert int(setting(con, "threads")) == 2
        assert setting(con, "memory_limit") == "1.0 GiB"
        assert str(setting(con, "preserve_insertion_order")).lower() in {"false", "0"}
        assert Path(setting(con, "temp_directory")).resolve().is_relative_to(tmp_path.resolve())
    after = duckdb.sql("SELECT current_setting('threads')").fetchone()[0]
    assert before == after  # global connection untouched


def test_session_explicit_temp_directory(tmp_path):
    spill = tmp_path / "spill_here"
    spill.mkdir()
    (spill / "keep.txt").write_text("x")
    with duckdb_session(compute_limits(machine()), temp_directory=str(spill)) as con:
        assert Path(setting(con, "temp_directory")).resolve() == spill.resolve()
    assert (spill / "keep.txt").exists()  # the caller's folder is never deleted


def test_session_default_spill_under_output_and_removed(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with duckdb_session(compute_limits(machine())) as con:
        spill = Path(setting(con, "temp_directory"))
        assert spill.resolve().parent == (tmp_path / "output").resolve() or \
            (tmp_path / "output").resolve() in spill.resolve().parents
        assert spill.exists()
    assert not spill.exists()
    with pytest.raises(duckdb.ConnectionException):
        con.execute("SELECT 1")


def test_session_cleans_up_when_body_raises(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with pytest.raises(RuntimeError, match="boom"):
        with duckdb_session(compute_limits(machine())) as con:
            spill = Path(setting(con, "temp_directory"))
            assert spill.exists()
            raise RuntimeError("boom")
    assert not spill.exists()
    with pytest.raises(duckdb.ConnectionException):
        con.execute("SELECT 1")


def test_session_default_limits_when_none(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with duckdb_session() as con:
        assert con.execute("SELECT 1").fetchone() == (1,)


def test_session_spill_under_output_directory_private(tmp_path):
    out = tmp_path / "project" / "output"
    with duckdb_session(compute_limits(machine()), output_directory=str(out)) as con:
        spill = Path(setting(con, "temp_directory"))
        assert spill.resolve().parent == out.resolve()
        if os.name != "nt":
            assert stat.S_IMODE(spill.stat().st_mode) == 0o700
    assert not spill.exists()
    assert out.is_dir()


def test_session_spill_folder_named_and_gitignored(tmp_path, monkeypatch):
    monkeypatch.setattr(socket, "gethostname", lambda: "nodeA")
    with duckdb_session(compute_limits(machine()), output_directory=str(tmp_path)) as con:
        spill = Path(setting(con, "temp_directory"))
        started = int(psutil.Process().create_time())
        assert spill.name.startswith(f"duckdb_spill_{host_hash('nodeA')}_{os.getpid()}_{started}_")
        assert "nodeA" not in spill.name
        assert (spill / ".gitignore").read_text().strip() == "*"


def host_hash(name):
    return _host_hash(name, _pid_namespace())


def test_host_hash_differs_by_hostname_and_pid_namespace():
    hashes = {_host_hash("node_1", ""), _host_hash("node-1", ""),
              _host_hash("node-1", "pid:[4026531836]"), _host_hash("node-1", "pid:[4026532201]")}
    assert len(hashes) == 4 and all(len(h) == 8 and h.isalnum() for h in hashes)


def test_session_spill_names_differ_for_hostnames_that_sanitize_alike(tmp_path, monkeypatch):
    names = []
    for host in ("node_1", "node-1"):
        monkeypatch.setattr(socket, "gethostname", lambda host=host: host)
        with duckdb_session(compute_limits(machine()), output_directory=str(tmp_path)) as con:
            names.append(Path(setting(con, "temp_directory")).name.split("_")[2])
    assert names[0] != names[1]


def dead_pid():
    p = subprocess.Popen([sys.executable, "-c", "pass"])
    p.wait()
    if psutil.pid_exists(p.pid):
        pytest.skip("pid reused at once")
    return p.pid


def session_warnings(caplog):
    return [r.getMessage() for r in caplog.records
            if r.name == "clifpy.utils._duckdb_config" and r.levelno == logging.WARNING]


def test_session_removes_only_this_hosts_dead_spill_folders(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(socket, "gethostname", lambda: "nodeA")
    monkeypatch.setattr(logging.getLogger("clifpy"), "propagate", True)
    caplog.set_level(logging.WARNING, logger="clifpy.utils._duckdb_config")
    dead, live = dead_pid(), os.getppid()
    started = int(psutil.Process(live).create_time())
    a, b = host_hash("nodeA"), host_hash("nodeB")
    target = tmp_path / "elsewhere"
    target.mkdir()
    folders = {
        "stale": tmp_path / f"duckdb_spill_{a}_{dead}_{started}_x1y2",
        # a restarted container: same pid, but that process started at another time
        "same_pid_other_start": tmp_path / f"duckdb_spill_{a}_{live}_{started - 3600}_x1y2",
        "live": tmp_path / f"duckdb_spill_{a}_{live}_{started}_x1y2",
        "other_host": tmp_path / f"duckdb_spill_{b}_{dead}_{started}_x1y2",
        "not_a_pid": tmp_path / f"duckdb_spill_{a}_abc_{started}_x1y2",
        "no_start_time": tmp_path / f"duckdb_spill_{a}_{dead}_x1y2",
        "unrelated": tmp_path / "logs",
    }
    for f in folders.values():
        f.mkdir()
        (f / "rows.tmp").write_text("x")
    link = tmp_path / f"duckdb_spill_{a}_{dead}_{started}_link"
    try:
        link.symlink_to(target, target_is_directory=True)
    except OSError:  # Windows without the symlink privilege
        link = None
    with duckdb_session(compute_limits(machine()), output_directory=str(tmp_path)):
        pass
    assert not folders.pop("stale").exists()
    assert not folders.pop("same_pid_other_start").exists()
    assert all(f.exists() for f in folders.values())
    if link is not None:
        assert link.is_symlink() and target.is_dir()
    # one warning: the other host's folder as a count, no names or paths
    (warning,) = session_warnings(caplog)
    assert warning.startswith("1 DuckDB spill folder(s) from other machines")
    assert b not in warning and str(tmp_path) not in warning


def test_session_warns_and_keeps_body_error_when_folder_cannot_be_removed(
        tmp_path, monkeypatch, caplog):
    def fail(path, *args, **kwargs):
        raise PermissionError("locked")
    monkeypatch.setattr(time, "sleep", lambda s: None)
    # setup_logging (run by other tests) stops 'clifpy' propagating to caplog's root handler
    monkeypatch.setattr(logging.getLogger("clifpy"), "propagate", True)
    caplog.set_level(logging.WARNING, logger="clifpy.utils._duckdb_config")
    with pytest.raises(RuntimeError, match="boom"):
        with duckdb_session(compute_limits(machine()), output_directory=str(tmp_path)) as con:
            spill = setting(con, "temp_directory")
            monkeypatch.setattr(shutil, "rmtree", fail)
            raise RuntimeError("boom")
    warnings = [r for r in caplog.records
                if r.name == "clifpy.utils._duckdb_config" and r.levelno == logging.WARNING]
    assert len(warnings) == 1 and str(Path(spill).name) in warnings[0].getMessage()
    assert str(tmp_path) not in warnings[0].getMessage()  # folder name only, not the user's path


def test_session_retries_removal(tmp_path, monkeypatch, caplog):
    real_rmtree, calls = shutil.rmtree, []
    def flaky(path, *args, **kwargs):
        calls.append(path)
        if len(calls) == 1:
            raise PermissionError("locked for a moment")
        real_rmtree(path, *args, **kwargs)
    monkeypatch.setattr(time, "sleep", lambda s: None)
    monkeypatch.setattr(logging.getLogger("clifpy"), "propagate", True)
    with duckdb_session(compute_limits(machine()), output_directory=str(tmp_path)) as con:
        spill = Path(setting(con, "temp_directory"))
        monkeypatch.setattr(shutil, "rmtree", flaky)
    assert not spill.exists() and len(calls) == 2
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


@pytest.mark.skipif(os.name == "nt" or (hasattr(os, "geteuid") and os.geteuid() == 0),
                    reason="needs POSIX permissions and a non-root user")
def test_session_read_only_working_folder_says_what_to_set(tmp_path, monkeypatch):
    ro = tmp_path / "ro"
    ro.mkdir()
    ro.chmod(0o555)
    monkeypatch.chdir(ro)
    try:
        with pytest.raises(OSError, match="output_directory") as err:
            with duckdb_session(compute_limits(machine())):
                pass
        assert "temp_directory" in str(err.value)
    finally:
        ro.chmod(0o755)


def test_session_caps_spill_disk_at_half_the_free_space(tmp_path, monkeypatch):
    seen = []
    def fake_usage(path):
        seen.append(Path(path))
        return SimpleNamespace(total=100 * GiB, used=90 * GiB, free=10 * GiB)
    monkeypatch.setattr(shutil, "disk_usage", fake_usage)
    with duckdb_session(compute_limits(machine()), output_directory=str(tmp_path)) as con:
        assert setting(con, "max_temp_directory_size") == "5.0 GiB"
    assert seen and all(tmp_path.resolve() in [p.resolve(), *p.resolve().parents] for p in seen)


@pytest.mark.parametrize("value", [3 * GiB, "3GiB"])
def test_override_spill_disk_cap(tmp_path, value):
    limits = compute_limits(machine(), {"max_temp_directory_size": value})
    assert limits.max_temp_directory_size_bytes == 3 * GiB
    with duckdb_session(limits, output_directory=str(tmp_path)) as con:
        assert setting(con, "max_temp_directory_size") == "3.0 GiB"


@pytest.fixture
def kolkata_tz(monkeypatch):
    # the machine's zone must not leak into day boundaries
    monkeypatch.setenv("TZ", "Asia/Kolkata")
    if hasattr(time, "tzset"):
        time.tzset()
    yield
    monkeypatch.undo()
    if hasattr(time, "tzset"):
        time.tzset()


def test_session_time_zone_utc_by_default(tmp_path, kolkata_tz):
    with duckdb_session(compute_limits(machine()), output_directory=str(tmp_path)) as con:
        assert setting(con, "TimeZone") == "UTC"


def test_session_time_zone_passed(tmp_path, kolkata_tz):
    with duckdb_session(compute_limits(machine()), output_directory=str(tmp_path),
                        time_zone="America/Chicago") as con:
        assert setting(con, "TimeZone") == "America/Chicago"


# --- 6. spill -------------------------------------------------------------

def test_query_over_memory_limit_spills_instead_of_failing(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    limits = compute_limits(machine(), {"memory_limit": "100MB", "threads": 1})
    with duckdb_session(limits) as con:
        # ~5M rows sorted by a hash string is several times 100MB; the open result
        # holds the sorted runs, so a cursor on the same database sees them on disk
        res = con.execute(
            "SELECT md5(i::varchar) || md5((i+1)::varchar) h "
            "FROM range(5000000) t(i) ORDER BY h"
        )
        assert res.fetchone() is not None
        n_files, n_bytes = con.cursor().execute(
            "SELECT count(*), coalesce(sum(size), 0) FROM duckdb_temporary_files()"
        ).fetchone()
    assert n_files > 0 and n_bytes > 0
