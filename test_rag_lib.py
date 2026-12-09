import sys

sys.path.insert(0, "dags")
from rag_lib import chunk_text  # noqa: E402


def test_chunk_text():
    assert chunk_text("") == []
    assert chunk_text("one two three") == ["one two three"]

    words = [str(i) for i in range(361)]
    chunks = chunk_text(" ".join(words), size=200, overlap=40)
    assert len(chunks) == 3
    assert chunks[0].split()[-40:] == chunks[1].split()[:40]  # overlap kept
    assert chunks[-1].split()[-1] == "360"  # nothing lost at the end


if __name__ == "__main__":
    test_chunk_text()
    print("ok")
