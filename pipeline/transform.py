"""Transform step: run dbt (seed + models + tests) against the DuckDB warehouse."""
from __future__ import annotations

import logging
import os
import subprocess

from pipeline import config

log = logging.getLogger(__name__)


def run_dbt(command: str = "build") -> None:
    env = {**os.environ, "DBT_PROFILES_DIR": str(config.DBT_DIR),
           "WAREHOUSE_PATH": str(config.WAREHOUSE)}
    cmd = ["dbt", command, "--project-dir", str(config.DBT_DIR)]
    log.info("Running: %s", " ".join(cmd))
    result = subprocess.run(cmd, env=env, capture_output=True, text=True)
    log.info(result.stdout[-4000:])
    if result.returncode != 0:
        log.error(result.stderr[-4000:])
        raise RuntimeError(f"dbt {command} failed (exit {result.returncode})")
