"""Human approval gate for the planner's decisions.

Usage (source scripts/env.sh first):
  python scripts/pipeline/approvals.py list [--run RUN_ID] [--status pending]
  python scripts/pipeline/approvals.py show ID
  python scripts/pipeline/approvals.py approve ID [--comment TEXT] [--by NAME]
  python scripts/pipeline/approvals.py reject ID --comment TEXT [--by NAME]
  python scripts/pipeline/approvals.py change ID --choice N --comment TEXT [--by NAME]
  python scripts/pipeline/approvals.py finalize RUN_ID
"""

from __future__ import annotations

import argparse
import getpass
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from pipelineiq import ops_store  # noqa: E402
from pipelineiq.settings import load_settings  # noqa: E402
from pipelineiq.spec_approval import ApprovalError, SpecNotApprovable, decide, finalize_spec  # noqa: E402


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    ls = sub.add_parser("list")
    ls.add_argument("--run")
    ls.add_argument("--status", choices=["pending", "approved", "rejected", "changed"])
    sub.add_parser("show").add_argument("id", type=int)
    for name in ("approve", "reject", "change"):
        p = sub.add_parser(name)
        p.add_argument("id", type=int)
        p.add_argument("--comment")
        p.add_argument("--by", default=getpass.getuser())
        if name == "change":
            p.add_argument("--choice", type=int, required=True)
    sub.add_parser("finalize").add_argument("run_id")
    return parser


def main(argv: list[str]) -> int:
    args = build_parser().parse_args(argv[1:])
    settings = load_settings()
    dsn = settings.ops_db_dsn
    try:
        if args.command == "list":
            for r in ops_store.list_approval_requests(dsn, args.run, args.status):
                print(f"{r['id']:>4} {r['run_id']:<24} {r['decision_id']:<5} {r['status']:<9} {r['summary'][:80]}")
        elif args.command == "show":
            r = ops_store.get_approval_request(dsn, args.id)
            if r is None:
                print(f"no approval request {args.id}")
                return 1
            print(json.dumps(r, indent=2, default=str, ensure_ascii=False))
            for i, alt in enumerate(r["alternatives"], 1):
                print(f"  alternative {i}: {alt}")
        elif args.command == "finalize":
            print(f"approved spec: {finalize_spec(ops_store, dsn, settings, args.run_id)}")
        else:
            r = decide(ops_store, dsn, args.id, args.command, args.by, args.comment, getattr(args, "choice", None))
            print(f"{r['decision_id']} -> {r['status']} by {r['decided_by']}")
    except SpecNotApprovable as exc:
        print(f"FAIL: {exc}")
        return 1
    except (ApprovalError, ValueError, FileNotFoundError) as exc:
        print(f"FAIL: {exc}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
