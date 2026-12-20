import json
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]


def test_score_script_reproduces_headline(tmp_path):
    out = tmp_path / "scores.json"
    pred = REPO / "release/predictions/v1b_llm_cited_guided_opus55.jsonl"
    done = subprocess.run([sys.executable, str(REPO / "scripts/score.py"), "--pred", str(pred),
                           "--method", "t", "--out", str(out)], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    assert "all_dedup" in done.stdout and "75.4" in done.stdout
    assert out.exists() and json.loads(out.read_text(encoding="utf-8"))


def test_score_script_missing_file(tmp_path):
    done = subprocess.run([sys.executable, str(REPO / "scripts/score.py"), "--pred", str(tmp_path / "none.jsonl")],
                          capture_output=True, text=True)
    assert done.returncode == 2
