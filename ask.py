"""Ask a question: search OpenSearch, then let Claude answer using only those chunks."""
import sys

import anthropic

sys.path.insert(0, "dags")
import rag_lib  # noqa: E402

SYSTEM = (
    "Answer only with the information in the provided documents. "
    "Cite the source file in brackets for each fact. "
    "If the documents do not contain the answer, say so. "
    "Answer in the language of the question, as plain text without XML tags."
)


def ask(question):
    hits = rag_lib.search(question)
    if not hits:
        return "No documents found. Run the ingest_docs DAG first."
    context = "\n\n".join(f"[{h['source']}]\n{h['text']}" for h in hits)

    response = anthropic.Anthropic().beta.messages.create(
        model="claude-opus-5-5",
        max_tokens=16000,
        output_config={"effort": "low"},
        betas=["server-side-fallback-2026-07-01"],
        fallbacks="default",
        system=SYSTEM,
        messages=[{"role": "user", "content": f"<documents>\n{context}\n</documents>\n\nQuestion: {question}"}],
    )
    if response.stop_reason == "refusal":
        return "The model declined to answer this question."
    return "".join(b.text for b in response.content if b.type == "text")


if __name__ == "__main__":
    print(ask(" ".join(sys.argv[1:]) or input("Pregunta: ")))
