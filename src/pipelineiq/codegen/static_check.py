"""Deterministic AST reviewer for generated code. Violations (with line numbers) feed the healer."""

from __future__ import annotations

import ast
import re
from dataclasses import dataclass

from pipelineiq.codegen.contract import ALLOWED_IMPORTS, ENTRYPOINT, TEST_EXTRA_IMPORTS
from pipelineiq.codegen.gold_contract import GOLD_ALLOWED_IMPORTS, GOLD_ENTRY_SIGNATURE, GOLD_ENTRYPOINT
from pipelineiq.codegen.silver_contract import (
    SILVER_ALLOWED_IMPORTS,
    SILVER_ENTRY_SIGNATURE,
    SILVER_ENTRYPOINT,
    SILVER_TEST_EXTRA_IMPORTS,
)

ENTRY_SIGNATURE = 'def load_bronze(source_path: str, table: dict, ctx: dict) -> "pyarrow.Table"'
BANNED_CALLS = {"eval", "exec", "compile", "__import__", "globals", "locals", "vars", "getattr", "setattr", "delattr",
                "breakpoint", "input", "exit", "quit", "help", "memoryview"}
BANNED_NAMES = {"environ", "getenv", "putenv", "__builtins__", "__loader__", "__spec__"}
WRITE_ATTRS = {"write_text", "write_bytes", "mkdir", "unlink", "rmdir", "touch", "symlink_to",
               "hardlink_to", "chmod", "write_table", "write_to_dataset", "write_feather", "to_parquet", "to_csv",
               "to_json", "to_excel", "to_sql"}
READ_FUNCS = {"read_csv", "read_parquet", "read_json", "read_ndjson", "read_excel", "read_ipc", "scan_csv",
              "scan_parquet", "scan_ndjson", "scan_ipc", "load_workbook", "open", "Path", "PurePath",
              "read_table", "ParquetFile", "read_csv_auto"}
_SQL_DANGER = re.compile(r"^\s*(copy|attach|install|load|export|pragma)\b", re.IGNORECASE)
_ABS_PATH = re.compile(r"^(/|~|[A-Za-z]:\\)|://|\.\./")
_SILVER_PATH = re.compile(r"://|\.\./")  # Silver code reads no files at all; only URLs and parent paths are suspicious
_WRITE_MODE = re.compile(r"[wax+]")


@dataclass(frozen=True)
class Violation:
    line: int
    rule: str
    message: str

    def __str__(self) -> str:
        return f"line {self.line} [{self.rule}] {self.message}"


def _root(name: str) -> str:
    return name.split(".")[0]


def check_code(source: str, *, entrypoint: bool = True, tests: bool = False, silver: bool = False,
               gold: bool = False) -> list[Violation]:
    """Static review. ``entrypoint`` requires the exact entry signature; ``tests`` also allows pytest.

    ``silver`` reviews a Silver transform or its tests: its own import list and entry point, and no file access of any
    kind (the data arrives in the arguments). ``gold`` reviews a Gold transform or its tests: the Silver rules, the Gold
    import list (adds zoneinfo) and the Gold entry point.
    """
    silver = silver or gold
    try:
        tree = ast.parse(source)
    except SyntaxError as exc:
        return [Violation(exc.lineno or 1, "syntax", f"syntax error: {exc.msg}")]
    base, extra = (SILVER_ALLOWED_IMPORTS, SILVER_TEST_EXTRA_IMPORTS) if silver else (ALLOWED_IMPORTS, TEST_EXTRA_IMPORTS)
    if gold:
        base = GOLD_ALLOWED_IMPORTS
    allowed = set(base) | (set(extra) if tests else set())
    path_pattern = _SILVER_PATH if silver else _ABS_PATH
    found: list[Violation] = []

    def add(node: ast.AST, rule: str, message: str) -> None:
        found.append(Violation(getattr(node, "lineno", 1), rule, message))

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if _root(alias.name) not in allowed:
                    add(node, "import", f"import of {alias.name!r} is not allowed; allowed: {sorted(allowed)}")
        elif isinstance(node, ast.ImportFrom):
            if node.level or _root(node.module or "") not in allowed:
                add(node, "import", f"import from {node.module or '.'!r} is not allowed; allowed: {sorted(allowed)}")
        elif isinstance(node, ast.Call):
            func = node.func
            name = func.id if isinstance(func, ast.Name) else func.attr if isinstance(func, ast.Attribute) else ""
            if isinstance(func, ast.Name) and name in BANNED_CALLS:
                add(node, "banned-call", f"call to {name}() is not allowed")
            if silver and name in READ_FUNCS:
                add(node, "path", f"{name}() is not allowed: Silver code reads no files; use the arguments")
            elif name in READ_FUNCS and node.args and isinstance(node.args[0], ast.Constant) \
                    and isinstance(node.args[0].value, str):
                add(node, "path", f"{name}() must read the path passed as argument, not the literal "
                                  f"{node.args[0].value!r}")
            if name == "open" and isinstance(func, ast.Name) and not silver:
                mode = node.args[1] if len(node.args) > 1 else next((k.value for k in node.keywords if k.arg == "mode"), None)
                if isinstance(mode, ast.Constant) and isinstance(mode.value, str) and _WRITE_MODE.search(mode.value):
                    add(node, "write", "open() for writing is not allowed; return a pyarrow.Table instead")
                elif mode is not None and not isinstance(mode, ast.Constant):
                    add(node, "write", "open() mode must be a literal read mode")
                if tests:
                    add(node, "path", "tests must not open files; use the bronze and landed fixtures")
                elif node.args and not (isinstance(node.args[0], ast.Name) and node.args[0].id == "source_path"):
                    add(node, "path", "open() may only open source_path")
        elif isinstance(node, ast.Attribute):
            if node.attr in WRITE_ATTRS or node.attr.startswith(("write_", "sink_")):
                add(node, "write", f".{node.attr} writes files; the runtime writes the output, return the table")
            if node.attr.startswith("__") and node.attr.endswith("__"):
                add(node, "dunder", f"access to {node.attr} is not allowed")
            if node.attr in BANNED_NAMES:
                add(node, "env", f"{node.attr} (environment access) is not allowed")
        elif isinstance(node, ast.Name):
            if node.id in BANNED_NAMES:
                add(node, "env", f"{node.id} is not allowed")
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            if path_pattern.search(node.value):
                add(node, "path", f"string {node.value[:40]!r} looks like a path or URL; only source_path may be read")
            elif _SQL_DANGER.match(node.value):
                add(node, "sql", f"SQL statement {node.value[:30]!r} is not allowed (no file or extension access)")
    if entrypoint:
        found += _check_gold_entrypoint(tree) if gold else _check_silver_entrypoint(tree) if silver else \
            _check_entrypoint(tree)
    return sorted(found, key=lambda v: (v.line, v.rule))


def _check_entrypoint(tree: ast.Module) -> list[Violation]:
    funcs = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == ENTRYPOINT]
    if not funcs:
        return [Violation(1, "entrypoint", f"missing module-level {ENTRY_SIGNATURE}")]
    fn = funcs[0]
    args = fn.args
    names = [a.arg for a in args.args]
    ann = [ast.unparse(a.annotation) if a.annotation else None for a in args.args]
    ret = ast.unparse(fn.returns).strip("'\"") if fn.returns else None
    good = (names == ["source_path", "table", "ctx"] and ann == ["str", "dict", "dict"]
            and not (args.vararg or args.kwarg or args.kwonlyargs or args.posonlyargs or args.defaults)
            and ret in ("pyarrow.Table", "pa.Table"))
    if good:
        return []
    return [Violation(fn.lineno, "entrypoint", f"signature must be exactly: {ENTRY_SIGNATURE}")]


def _check_silver_entrypoint(tree: ast.Module) -> list[Violation]:
    funcs = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == SILVER_ENTRYPOINT]
    if not funcs:
        return [Violation(1, "entrypoint", f"missing module-level {SILVER_ENTRY_SIGNATURE}")]
    fn = funcs[0]
    args = fn.args
    names = [a.arg for a in args.args]
    ann = [ast.unparse(a.annotation) if a.annotation else None for a in args.args]
    ret = ast.unparse(fn.returns) if fn.returns else None
    good = (names == ["inputs", "refs", "plan", "ctx"] and ann == ["dict"] * 4
            and not (args.vararg or args.kwarg or args.kwonlyargs or args.posonlyargs or args.defaults)
            and ret == "dict")
    if good:
        return []
    return [Violation(fn.lineno, "entrypoint", f"signature must be exactly: {SILVER_ENTRY_SIGNATURE}")]


def _check_gold_entrypoint(tree: ast.Module) -> list[Violation]:
    funcs = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == GOLD_ENTRYPOINT]
    if not funcs:
        return [Violation(1, "entrypoint", f"missing module-level {GOLD_ENTRY_SIGNATURE}")]
    fn = funcs[0]
    args = fn.args
    names = [a.arg for a in args.args]
    ann = [ast.unparse(a.annotation) if a.annotation else None for a in args.args]
    ret = ast.unparse(fn.returns) if fn.returns else None
    good = (names == ["inputs", "plan", "ctx"] and ann == ["dict"] * 3
            and not (args.vararg or args.kwarg or args.kwonlyargs or args.posonlyargs or args.defaults)
            and ret == "dict")
    if good:
        return []
    return [Violation(fn.lineno, "entrypoint", f"signature must be exactly: {GOLD_ENTRY_SIGNATURE}")]
