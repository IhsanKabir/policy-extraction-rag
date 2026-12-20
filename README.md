# Citation-grounded extraction of airline refund and change conditions

Code and data for the paper *Asking for Evidence Helps, Enforcing It Can Hurt:
Citation-Grounded Extraction of Airline Refund and Change Conditions (A Pilot
Benchmark)* ([`paper/main.tex`](paper/main.tex)).

The benchmark has 250 clauses from 12 public airline documents (11 carriers):
166 labelled with a 12-field schema (topic, action, penalty type, amount,
currency, percentage, fare difference, time window, before/after departure,
tax refund rule, eligibility conditions, exceptions) and 84 marked as stating
no rule. It compares a keyword rule baseline, Qwen2.5-7B and Claude Sonnet 5.5
and Opus 5.5, with and without a citation condition (quote every value; a
gate removes values whose quote is not in the clause), and separates the
effect of asking for quotes from the effect of enforcing them.

**Status:** pilot. The gold labels come mainly from one annotator (the
author), with a 50-clause second-annotator study; see the paper's
Limitations section before relying on any absolute score.

## Reproduce the results

```bash
pip install -r requirements-paper.txt     # only needed for extraction runs and tests
python scripts/reproduce.py               # rebuilds everything from release/, checks every results file
python scripts/regate_check.py            # re-applies the citation gate to every stored model reply
python scripts/check_paper_numbers.py     # traces every number in paper/main.tex to a results file
python -m pytest tests
```

`reproduce.py` uses only the standard library and this repository. It
reproduces the metrics from the saved predictions; rerunning the models
(`extractors/claude_batch.py`, `extractors/llm_pipeline.py`) uses the same
prompts and settings, but hosted models can change behind a fixed name.

## Score your own model

Anyone can test a model on this benchmark. No API keys or extra packages are
needed for scoring; Python 3.11 or newer and this repository are enough.

**1. Get the data.**

```bash
git clone https://github.com/IhsanKabir/policy-extraction-rag.git
cd policy-extraction-rag
```

The 250 clauses are in `release/clauses.jsonl`, one JSON object per line. Your
model reads `clause_text` (the surrounding passage is in `chunk_text` if you
want context) and keeps the `record_id`.

**2. Run your model and save one line per clause** with the `record_id` and any
of the 12 fields. Leave a field out, or set it to `null`, when the clause does
not state it: a value where the gold is empty counts against precision.

| Field | Values |
|---|---|
| `policy_topic` | `refund`, `reissue_change`, `cancellation`, `no_show`, `go_show`, `waiver`, `other` |
| `action` | `allowed`, `not_allowed`, `conditional`, `unknown` |
| `penalty_type` | `fixed_amount`, `percentage`, `forfeiture`, `free`, `fare_difference_only`, `tax_only`, `mixed`, `unknown` |
| `before_after_departure` | `before_departure`, `after_departure`, `both`, `not_applicable`, `unknown` |
| `penalty_amount`, `penalty_percent` | numbers |
| `fare_difference_required` | `true` or `false` |
| `penalty_currency`, `time_window`, `tax_refund_rule` | text (e.g. `"THB"`, `"24 hours"`) |
| `eligibility_conditions`, `exceptions` | lists of text |

Field definitions and edge cases are in [`docs/LABELING_GUIDE.md`](docs/LABELING_GUIDE.md).
A minimal loop:

```python
import json

def my_model(clause: str) -> dict:
    # replace with your extractor; return only the fields the clause states
    return {"policy_topic": "refund", "action": "not_allowed"} if "refund" in clause.lower() else {}

with open("release/clauses.jsonl", encoding="utf-8") as src, \
     open("my_predictions.jsonl", "w", encoding="utf-8") as out:
    for line in src:
        clause = json.loads(line)
        pred = {"record_id": clause["record_id"], **my_model(clause["clause_text"])}
        out.write(json.dumps(pred) + "\n")
```

**3. Score it.**

```bash
python scripts/score.py --pred my_predictions.jsonl --method my-model
```

The script rebuilds the gold labels from `release/` and prints micro F1 with a
95% bootstrap interval, plus topic and action accuracy, for each view. Compare
with the paper on the `all_dedup` row (132 clauses after near-duplicate
removal, against annotator A). Add `--labels adjudicated` or
`--labels annotator_b_iaa` to score against the other label sets, and
`--out scores.json` to save the full results.

**Scores to compare against** (micro F1 x100, `all_dedup`, annotator A):

| System | Micro F1 |
|---|---|
| Keyword rule baseline | 48.6 |
| Qwen2.5-7B, plain prompt | 45.2 |
| Claude Sonnet 5.5, plain prompt | 63.5 |
| Claude Opus 5.5, plain prompt | 65.6 |
| Claude Opus 5.5 + citations + guide (best) | 75.4 |

These scores cover only the 132 clauses that state a rule. The paper also
scores the 84 clauses without a rule (Section 5.5), where filling any field is
wrong.

## Layout

| Path | Contents |
|---|---|
| `release/` | the benchmark: clauses, all label sets, provenance snapshots, samples, every system's predictions, retriever rankings, checksums ([data card](release/README.md)) |
| `paper/` | the paper source and the number allowlist |
| `docs/LABELING_GUIDE.md` | the annotation guide |
| `evals/v1b_eval.py` | the scorer |
| `extractors/` | LLM extraction (Ollama and Claude Message Batches), prompts, citation gate |
| `scripts/` | agreement, adjudication, provenance audit, error analysis, variance, retrieval, rule detection, robustness, manual audits, release export and reproduction |
| `results/` | committed results; `reproduce.py` checks them |
| `api/`, `web/`, `ingestion/` | the earlier retrieval and labelling prototype the data was collected with |

## Licences

Code: MIT ([`LICENSE`](LICENSE)). Annotations and model outputs: CC BY 4.0
([`release/LICENSE-DATA.md`](release/LICENSE-DATA.md)). The airline clause
text is not covered by either licence; copyright stays with the carriers, and
any carrier's text will be removed on request.
