"""Sandbox entry script for Gold (runs in the subprocess; imports nothing from pipelineiq).

Usage: python -I _runner_gold.py <code.py> <bundle_dir> <out_dir>
Reads ``<bundle_dir>/{inputs/*.parquet, plan.json, ctx.json}``, blocks network access, calls ``transform_gold`` and
writes ``<out_dir>/gold.parquet``.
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
    spec = importlib.util.spec_from_file_location("generated_gold", code_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    import pyarrow as pa
    import pyarrow.parquet as pq

    plan = json.loads((bundle / "plan.json").read_text(encoding="utf-8"))
    ctx = json.loads((bundle / "ctx.json").read_text(encoding="utf-8"))
    inputs = {name: pq.read_table(bundle / "inputs" / (name + ".parquet")) for name in plan["inputs"]}
    result = module.transform_gold(inputs, plan, ctx)
    if not isinstance(result, dict) or set(result) != {"gold"}:
        raise TypeError("transform_gold must return a dict with exactly the key 'gold'")
    if not isinstance(result["gold"], pa.Table):
        raise TypeError(f"gold must be a pyarrow.Table, got {type(result['gold']).__name__}")
    out_dir.mkdir(parents=True, exist_ok=True)
    pq.write_table(result["gold"], out_dir / "gold.parquet")
    print(json.dumps({"gold_rows": result["gold"].num_rows}))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
