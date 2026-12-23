"""Build every table twice from one data folder, in Python and in DocSpec, and list differences.

    python docspec/compare_all.py DATA_FOLDER WORK_FOLDER DOCSPEC [TABLE ...]

DATA_FOLDER must be a copy, since the Python side writes its tables into it. DOCSPEC is the
docspec program. Tables that Python did not write are skipped.
"""

from collections import defaultdict
import json
from pathlib import Path
import subprocess
import sys

import build
import compare

ROOT = build.HERE.parent


def built_by_python(data: Path, work: Path) -> dict[str, Path]:
    log = work / "python.log"
    if not log.exists():
        with log.open("w") as out:
            subprocess.run(
                [sys.executable, "-m", "companions.mart", "--data-dir", str(data)],
                cwd=ROOT,
                stdout=out,
                stderr=out,
                check=True,
            )
    newest = defaultdict(list)
    for path in data.rglob("*.parquet"):
        if path.stem in build.OUTPUTS:
            newest[path.stem].append(path)
    return {name: max(paths, key=lambda p: p.stat().st_mtime) for name, paths in newest.items()}


def main() -> None:
    data, work = (Path(value).resolve() for value in sys.argv[1:3])
    work.mkdir(parents=True, exist_ok=True)
    python = built_by_python(data, work)
    for name in sys.argv[4:] or list(build.OUTPUTS):
        if name not in python:
            print(f"{name}: skipped, Python did not write it", flush=True)
            continue
        folder = work / f"docspec-{name}"
        (folder / "tmp").mkdir(parents=True)
        spec = folder / "job.json"
        spec.write_text(json.dumps(build.job(data, folder / "out", folder / "tmp", [name])))
        run = subprocess.run(
            [sys.argv[3], "--limits", str(build.HERE / "limits.json"), "job", "--spec", str(spec)],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )
        if run.returncode:
            print(f"{name}: failed\n  {run.stderr[-1500:]}", flush=True)
            continue
        files = python[name], folder / "out" / f"{name}.parquet", build.OUTPUTS[name]["order"]
        found, empty = compare.differences(*files), compare.empty_columns(*files)
        print(f"{name}: {len(found) or 'no'} differences", *found, sep="\n  ", flush=True)
        if empty:
            print(f"  not tested, empty on both sides: {', '.join(empty)}", flush=True)


if __name__ == "__main__":
    main()
