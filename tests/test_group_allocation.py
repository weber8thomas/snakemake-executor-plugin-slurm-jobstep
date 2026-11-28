"""The job-internal scheduler of a group job must stay within the allocation."""

import shlex
from unittest.mock import MagicMock, patch

from snakemake_executor_plugin_slurm_jobstep import Executor

BASE = "snakemake_interface_executor_plugins.executors.real.RealExecutor.get_job_args"


def _executor():
    executor = Executor.__new__(Executor)
    executor.workflow = MagicMock()
    return executor


def _job(is_group, threads=4, mem_mb=24000):
    job = MagicMock()
    job.is_group.return_value = is_group
    job.threads = threads
    job.resources = {"mem_mb": mem_mb, "runtime": 60}
    return job


def _fake_base(self, job, **kwargs):
    return f"--target-jobs x --cores {kwargs.get('cores', 'all')}"


def test_group_job_gets_allocation_cores_and_memory():
    with patch(BASE, _fake_base):
        args = shlex.split(_executor().get_job_args(_job(True)))
    assert args[args.index("--cores") + 1] == "4"
    assert args[args.index("--resources") + 1] == "mem_mb=24000"


def test_single_job_unchanged():
    with patch(BASE, _fake_base):
        args = _executor().get_job_args(_job(False))
    assert args == "--target-jobs x --cores all"


def test_group_job_without_memory_gets_cores_only():
    job = _job(True, threads=2)
    job.resources = {"runtime": 60}
    with patch(BASE, _fake_base):
        args = shlex.split(_executor().get_job_args(job))
    assert args[args.index("--cores") + 1] == "2"
    assert "--resources" not in args
