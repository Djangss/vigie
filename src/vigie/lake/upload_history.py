"""Upload converted adsb.lol history (ops/adsblol_history.py output) into the raw bucket, write-once.

  python -m vigie.lake.upload_history /in     # /in holds history.adsb/dt=.../hour=.../*.parquet

Only the history.adsb prefix is accepted: live raw topics are never written from here. Prints counts only.
"""

import sys
from pathlib import Path

from pyarrow.fs import FileSystem

from vigie.lake.reference import put_once

PREFIX = "history.adsb"


def upload(fs: FileSystem, src: Path, bucket: str) -> dict[str, int]:
    files = sorted(src.glob(f"{PREFIX}/dt=*/hour=*/*.parquet"))
    if not files:
        raise SystemExit(f"no {PREFIX}/dt=*/hour=*/*.parquet under {src}")
    n = {"uploaded": 0, "already present": 0}
    for f in files:
        n["uploaded" if put_once(fs, f"{bucket}/{f.relative_to(src).as_posix()}", f.read_bytes()) else "already present"] += 1
    return n


def main() -> None:
    from vigie.__main__ import s3_filesystem
    from vigie.config import Settings

    s = Settings.from_env()
    n = upload(s3_filesystem(s), Path(sys.argv[1]), s.s3_bucket)
    print(", ".join(f"{k} {v}" for k, v in n.items()))


if __name__ == "__main__":
    main()
