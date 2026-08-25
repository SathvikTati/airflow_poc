"""Single logging entry point so ETL steps are traceable in Airflow task logs."""
from __future__ import annotations

import logging
import os
import sys

from utils.paths import logs_dir

_CONFIGURED = False
_FORMAT = "%(asctime)s %(levelname)-7s [%(name)s] %(message)s"


def _configure() -> None:
    global _CONFIGURED
    if _CONFIGURED:
        return
    _CONFIGURED = True

    logger = logging.getLogger("etl")
    logger.setLevel(os.environ.get("ETL_LOG_LEVEL", "INFO").upper())
    logger.propagate = True  # Airflow captures the root handlers

    if not logger.handlers:
        # Under Airflow the root logger already writes to the task log, so adding
        # our own stream handler there would double every line.
        if not logging.getLogger().handlers:
            stream = logging.StreamHandler(sys.stdout)
            stream.setFormatter(logging.Formatter(_FORMAT))
            logger.addHandler(stream)
        try:
            file_handler = logging.FileHandler(logs_dir() / "etl.log")
            file_handler.setFormatter(logging.Formatter(_FORMAT))
            logger.addHandler(file_handler)
        except OSError:
            pass  # stdout only


def get_logger(name: str) -> logging.Logger:
    _configure()
    return logging.getLogger(f"etl.{name}")
