"""Run both gates on each exported snapshot and write one receipt."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from dataprof import QualityCheck, QualityGateResult, combine_verdicts, profile

DBT_ADAPTER = "dbt-duckdb==1.11.1"
DBT_CORE = "dbt-core==1.10.23"
DBT_PROJECT = Path(__file__).resolve().parent / "dbt"


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def artifact(path: Path, receipt_dir: Path) -> dict:
    return {"path": Path(os.path.relpath(path, receipt_dir)).as_posix(), "sha256": digest(path)}


def dataprof_check(parquet: Path, output: Path) -> None:
    result: QualityGateResult = profile(parquet).check(
        min_rows=2, max_null_percentage={"order_id": 0.0}
    )
    checks: tuple[QualityCheck, ...] = result.checks
    print(f"dataprof {combine_verdicts([result])} ({len(checks)} checks) on {parquet}")
    output.write_bytes(result.to_json().encode("utf-8"))


def dbt_check(parquet: Path, output: Path) -> None:
    with tempfile.TemporaryDirectory(prefix="publish-dbt-") as directory:
        scratch = Path(directory)
        shutil.copyfile(DBT_PROJECT / "profiles.yml", scratch / "profiles.yml")
        command = [
            os.getenv("PUBBAR_UV", "uv"), "run", "--no-project", "--python", "3.13",
            "--with", DBT_ADAPTER, "--with", DBT_CORE, "dbt", "test",
            "--project-dir", str(DBT_PROJECT), "--profiles-dir", str(scratch),
            "--target-path", str(scratch / "target"), "--log-path", str(scratch / "log"),
            "--vars", json.dumps({"snapshot_parquet": parquet.as_posix()}),
        ]
        env = dict(os.environ, DBT_SEND_ANONYMOUS_USAGE_STATS="false", DO_NOT_TRACK="1")
        process = subprocess.run(command, cwd=scratch, env=env, check=False)
        results = scratch / "target" / "run_results.json"
        # dbt returns 1 for a failing test and still emits its native result.
        if process.returncode not in (0, 1) or not results.is_file():
            raise RuntimeError(f"dbt did not produce run_results.json (exit {process.returncode})")
        shutil.copyfile(results, output)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--receipt", required=True, type=Path)
    parser.add_argument("manifests", nargs="+", type=Path)
    args = parser.parse_args()
    receipt = args.receipt.resolve()
    receipt.parent.mkdir(parents=True, exist_ok=True)
    inputs = []
    for path in args.manifests:
        manifest = json.loads(path.read_bytes())
        parquet = (path.parent / manifest["parquet"]["path"]).resolve()
        inputs.append((manifest, parquet))
    runs = {manifest["run_id"] for manifest, _ in inputs}
    tables = {manifest["table"] for manifest, _ in inputs}
    if len(runs) != 1 or len(tables) != len(inputs):
        parser.error("manifests must belong to one run and describe distinct tables")
    entries = []
    for manifest, parquet in inputs:
        expected = manifest["parquet"]["sha256"]
        if digest(parquet) != expected:
            raise ValueError(f"Parquet SHA-256 mismatch before gates: {parquet}")
        dataprof = parquet.with_name("dataprof.json")
        dbt = parquet.with_name("run_results.json")
        dataprof_check(parquet, dataprof)
        dbt_check(parquet, dbt)
        manifest["parquet"] = artifact(parquet, receipt.parent)
        if manifest["parquet"]["sha256"] != expected:
            raise ValueError(f"Parquet SHA-256 mismatch after gates: {parquet}")
        entries.append(dict(manifest, dataprof=artifact(dataprof, receipt.parent),
                            dbt=artifact(dbt, receipt.parent)))
    with tempfile.NamedTemporaryFile(dir=receipt.parent, delete=False) as stream:
        scratch_receipt = Path(stream.name)
        stream.write(json.dumps({"run_id": runs.pop(), "tables": entries}, indent=2).encode("utf-8"))
    try:
        scratch_receipt.replace(receipt)
    finally:
        scratch_receipt.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
