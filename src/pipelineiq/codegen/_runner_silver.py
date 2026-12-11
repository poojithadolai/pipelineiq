"""Sandbox entry script for Silver (runs in the subprocess; imports nothing from pipelineiq).

Usage: python -I _runner_silver.py <code.py> <bundle_dir> <out_dir>
Reads ``<bundle_dir>/{inputs/*.parquet, refs/*.parquet, plan.json, ctx.json}``, blocks network access, calls
``transform_silver`` and writes ``<out_dir>/{silver,quarantine}.parquet``.
"""

import importlib.util
import json
import socket
import sys
from pathlib import Path


def _no_network(*_args, **_kwargs):
    raise PermissionError("network access is not allowed in the sandbox")


for _name in ("create_connection", "getaddrinfo", "gethostbyname"):
    setattr(socket, _name, _no_network)
socket.socket.connect = _no_network  # type: ignore[method-assign]
socket.socket.connect_ex = _no_network  # type: ignore[method-assign]


def main(argv: list[str]) -> int:
    code_path, bundle, out_dir = argv[1], Path(argv[2]), Path(argv[3])
    spec = importlib.util.spec_from_file_location("generated_silver", code_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    import pyarrow as pa
    import pyarrow.parquet as pq

    inputs = {p.stem: pq.read_table(p) for p in sorted((bundle / "inputs").glob("*.parquet"))}
    refs = {p.stem: pq.read_table(p) for p in sorted((bundle / "refs").glob("*.parquet"))}
    plan = json.loads((bundle / "plan.json").read_text(encoding="utf-8"))
    ctx = json.loads((bundle / "ctx.json").read_text(encoding="utf-8"))
    # keep the plan's source order (the file system order of inputs is not meaningful)
    inputs = {s["table_id"]: inputs[s["table_id"]] for s in plan["sources"]}
    result = module.transform_silver(inputs, refs, plan, ctx)
    if not isinstance(result, dict) or set(result) != {"silver", "quarantine"}:
        raise TypeError("transform_silver must return a dict with exactly the keys 'silver' and 'quarantine'")
    for name in ("silver", "quarantine"):
        if not isinstance(result[name], pa.Table):
            raise TypeError(f"{name} must be a pyarrow.Table, got {type(result[name]).__name__}")
    out_dir.mkdir(parents=True, exist_ok=True)
    for name in ("silver", "quarantine"):
        pq.write_table(result[name], out_dir / f"{name}.parquet")
    print(json.dumps({"silver_rows": result["silver"].num_rows, "quarantine_rows": result["quarantine"].num_rows}))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
