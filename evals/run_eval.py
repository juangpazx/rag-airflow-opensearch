"""Retrieval eval: does each search mode return the right document for 30 real-style questions?

Metrics, averaged over all questions:
- hit@1:    the right document is the first result.
- recall@3: the right document is in the top 3 (what the LLM actually sees).
- MRR:      1 / position of the right document, 0 if missing.

Run from the repo root: python evals/run_eval.py
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "dags"))
MODES = ["bm25", "vector", "hybrid"]


def score(ranked, expected):
    """Metrics for one question, given the ranked list of sources."""
    if expected not in ranked:
        return {"hit@1": 0.0, "recall@3": 0.0, "MRR": 0.0}
    pos = ranked.index(expected) + 1
    return {"hit@1": float(pos == 1), "recall@3": float(pos <= 3), "MRR": 1 / pos}


def main():
    import rag_lib

    lines = (ROOT / "evals" / "questions.jsonl").read_text(encoding="utf-8").splitlines()
    questions = [json.loads(line) for line in lines if line.strip()]
    results, misses = {}, {}
    for mode in MODES:
        totals = {"hit@1": 0.0, "recall@3": 0.0, "MRR": 0.0}
        misses[mode] = []
        for q in questions:
            ranked = [h["source"] for h in rag_lib.search(q["question"], k=3, mode=mode)]
            s = score(ranked, q["source"])
            totals = {m: totals[m] + s[m] for m in totals}
            if s["hit@1"] == 0:
                misses[mode].append({"question": q["question"], "expected": q["source"], "got": ranked[:1]})
        results[mode] = {m: round(v / len(questions), 3) for m, v in totals.items()}

    print(f"{len(questions)} questions\n")
    print("| mode   | hit@1 | recall@3 | MRR   |\n|--------|-------|----------|-------|")
    for mode, r in results.items():
        print(f"| {mode:<6} | {r['hit@1']:.2f}  | {r['recall@3']:.2f}     | {r['MRR']:.2f}  |")
    (ROOT / "evals" / "results.json").write_text(
        json.dumps({"results": results, "misses": misses}, ensure_ascii=False, indent=2), encoding="utf-8")
    chart(results, ROOT / "img" / "eval.png")


def chart(results, out):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    metrics = ["hit@1", "recall@3", "MRR"]
    colors = {"bm25": "#9aa4b2", "vector": "#58a6ff", "hybrid": "#1f6feb"}
    fig, ax = plt.subplots(figsize=(8, 4.2), dpi=120)
    w = 0.26
    for i, mode in enumerate(results):
        xs = [j + (i - 1) * w for j in range(len(metrics))]
        bars = ax.bar(xs, [results[mode][m] for m in metrics], w, label=mode, color=colors[mode])
        ax.bar_label(bars, fmt="%.2f", fontsize=8, padding=2)
    ax.set_xticks(range(len(metrics)), metrics)
    ax.set_ylim(0, 1.1)
    ax.set_title("Retrieval quality on 30 questions (higher is better)")
    ax.spines[["top", "right"]].set_visible(False)
    ax.legend(frameon=False, loc="lower right")
    fig.tight_layout()
    fig.savefig(out)


if __name__ == "__main__":
    main()
