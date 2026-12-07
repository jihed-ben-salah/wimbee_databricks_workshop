"""Document chunking and AI Search (Vector Search) retrieval for the knowledge agent."""

from __future__ import annotations

from typing import Any

RETURN_COLUMNS = ["doc_name", "page", "text"]


def chunk_text(text: str, size: int = 800, overlap: int = 150) -> list[str]:
    """Split text into chunks of `size` characters.

    Each chunk starts `size - overlap` characters after the previous one, so neighbouring chunks overlap.
    """
    if overlap >= size:
        raise ValueError("overlap must be smaller than size")
    text = " ".join(text.split())
    return [text[start : start + size] for start in range(0, len(text), size - overlap)]


class DocumentSearch:
    """Thin wrapper around an AI Search Delta Sync index."""

    def __init__(self, endpoint: str, index_name: str, num_results: int = 5):
        self.endpoint, self.index_name, self.num_results = endpoint, index_name, num_results
        self._index = None

    @property
    def index(self):
        if self._index is None:
            from databricks.vector_search.client import VectorSearchClient

            self._index = VectorSearchClient(disable_notice=True).get_index(self.endpoint, self.index_name)
        return self._index

    def search(self, query: str, num_results: int | None = None) -> list[dict[str, Any]]:
        res = self.index.similarity_search(
            query_text=query, columns=RETURN_COLUMNS, num_results=num_results or self.num_results
        )
        rows = res.get("result", {}).get("data_array", [])
        return [
            {"doc_name": r[0], "page": r[1], "text": r[2], "score": round(r[3], 3) if len(r) > 3 else None}
            for r in rows
        ]


def format_passages(passages: list[dict[str, Any]]) -> str:
    """Passages as context for the model, each one labelled with its source."""
    return "\n\n".join(f"[{p['doc_name']}, page {p['page']}]\n{p['text']}" for p in passages)
