import hashlib
import logging
from pathlib import Path
import pandas as pd


def setup_logger(name):
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)

    if not logger.handlers:
        h = logging.StreamHandler()
        fmt = logging.Formatter(
            "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
        )
        h.setFormatter(fmt)
        logger.addHandler(h)

    return logger


def save_csv(df, path):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False, encoding="utf-8-sig")


def append_csv(df, path):
    Path(path).parent.mkdir(parents=True, exist_ok=True)

    if Path(path).exists():
        df.to_csv(path, mode="a", index=False, header=False, encoding="utf-8-sig")
    else:
        df.to_csv(path, index=False, encoding="utf-8-sig")


def record_hash(row):
    raw = "|".join([str(x) for x in row])
    return hashlib.md5(raw.encode()).hexdigest()