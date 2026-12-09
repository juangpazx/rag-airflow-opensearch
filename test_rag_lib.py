import sys

sys.path.insert(0, "dags")
sys.path.insert(0, "evals")
from rag_lib import chunk_text  # noqa: E402
from run_eval import score  # noqa: E402


def test_chunk_text():
    assert chunk_text("") == []
    assert chunk_text("one two three") == ["one two three"]

    words = [str(i) for i in range(361)]
    chunks = chunk_text(" ".join(words), size=200, overlap=40)
    assert len(chunks) == 3
    assert chunks[0].split()[-40:] == chunks[1].split()[:40]  # overlap kept
    assert chunks[-1].split()[-1] == "360"  # nothing lost at the end


def test_score():
    assert score(["a", "b", "c"], "a") == {"hit@1": 1.0, "recall@3": 1.0, "MRR": 1.0}
    assert score(["b", "c", "a"], "a") == {"hit@1": 0.0, "recall@3": 1.0, "MRR": 1 / 3}
    assert score(["b", "c"], "a") == {"hit@1": 0.0, "recall@3": 0.0, "MRR": 0.0}


if __name__ == "__main__":
    test_chunk_text()
    test_score()
    print("ok")
