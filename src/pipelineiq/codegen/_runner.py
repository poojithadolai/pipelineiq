"""Sandbox entry script (runs in the subprocess; imports nothing from pipelineiq).

Usage: python -I _runner.py <code.py> <source_path> <table.json> <ctx.json> <out.parquet>
Blocks network access, loads the generated module, calls ``load_bronze`` and writes the returned table.
"""

import importlib.util
import json
import socket
import sys


def _no_network(*_args, **_kwargs):
    raise PermissionError("network access is not allowed in the sandbox")


for _name in ("socket", "create_connection", "getaddrinfo", "gethostbyname"):
    setattr(socket, _name, _no_network) if _name != "socket" else None
socket.socket.connect = _no_network  # type: ignore[method-assign]
socket.socket.connect_ex = _no_network  # type: ignore[method-assign]


def main(argv: list[str]) -> int:
    code_path, source_path, table_json, ctx_json, out_path = argv[1:6]
    spec = importlib.util.spec_from_file_location("generated_loader", code_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    import pyarrow as pa
    import pyarrow.parquet as pq

    with open(table_json, encoding="utf-8") as fh:
        table = json.load(fh)
    with open(ctx_json, encoding="utf-8") as fh:
        ctx = json.load(fh)
    result = module.load_bronze(source_path, table, ctx)
    if not isinstance(result, pa.Table):
        raise TypeError(f"load_bronze must return a pyarrow.Table, got {type(result).__name__}")
    pq.write_table(result, out_path)
    print(json.dumps({"rows": result.num_rows, "columns": result.column_names}))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
