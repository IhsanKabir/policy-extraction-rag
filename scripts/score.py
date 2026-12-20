"""Score your own predictions on the benchmark, from release/ alone.

Rebuilds the gold labels from release/ in a temporary folder and runs the
paper's scorer (evals/v1b_eval.py) on your predictions file.

Predictions: one JSON object per line, keyed by the clause's record_id
(from release/clauses.jsonl), with any of the 12 schema fields
(see docs/policy_schema.md). Leave a field out, or set it to null, when the
clause does not state it. Example line:

    {"record_id": "...", "policy_topic": "refund", "action": "conditional",
     "penalty_type": "fixed_amount", "penalty_amount": 1500, "penalty_currency": "THB"}

Usage:
    python scripts/score.py --pred my_predictions.jsonl --method my-model
    python scripts/score.py --pred my_predictions.jsonl --labels adjudicated --out my_scores.json

The headline numbers in the paper are the "all_dedup" view against annotator A.
"""
from __future__ import annotations

import argparse
import subprocess
import sys
import tempfile
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
from scripts.export_release import LABEL_SETS  # noqa: E402
from scripts.reproduce import build_db, read_jsonl, write_jsonl  # noqa: E402

QUEUE = "data/real_pilot_manual_labeling_queue_v1c.jsonl"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--pred", type=Path, required=True, help="your predictions (JSONL)")
    ap.add_argument("--method", default="my-method", help="name shown in the report")
    ap.add_argument("--labels", choices=sorted(LABEL_SETS), default="annotator_a",
                    help="gold label set (default: annotator_a, as in the paper)")
    ap.add_argument("--out", type=Path, default=None, help="also write the full results JSON here")
    ap.add_argument("--release", type=Path, default=REPO / "release")
    args = ap.parse_args()

    pred = args.pred.resolve()
    if not pred.exists():
        print(f"predictions file not found: {pred}", file=sys.stderr)
        return 2
    release = args.release.resolve()
    with tempfile.TemporaryDirectory() as tmp:
        ws = Path(tmp)
        write_jsonl(ws / QUEUE, read_jsonl(release / "clauses.jsonl"))
        db = ws / LABEL_SETS[args.labels]
        build_db(read_jsonl(release / "labels" / f"{args.labels}.jsonl"), db)
        cmd = [sys.executable, "-W", "ignore", str(REPO / "evals/v1b_eval.py"),
               "--queue", QUEUE, "--labels-db", str(db), "--pred", str(pred), "--method", args.method]
        if args.out:
            cmd += ["--out", str(args.out.resolve())]
        return subprocess.run(cmd, cwd=ws).returncode


if __name__ == "__main__":
    raise SystemExit(main())
