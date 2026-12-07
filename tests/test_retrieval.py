import pytest

from workshop.retrieval import chunk_text, format_passages


def test_chunk_text_size_and_overlap():
    text = "word " * 1000
    chunks = chunk_text(text, size=800, overlap=150)
    assert all(len(c) <= 800 for c in chunks)
    assert chunks[0][-150:] == chunks[1][:150]  # the overlap is repeated


def test_chunk_text_normalizes_spaces():
    assert chunk_text("a   b\n\nc", size=10, overlap=2) == ["a b c"]


def test_chunk_text_rejects_bad_overlap():
    with pytest.raises(ValueError):
        chunk_text("abc", size=10, overlap=10)


def test_format_passages():
    out = format_passages([{"doc_name": "r.pdf", "page": 2, "text": "hello"}])
    assert out == "[r.pdf, page 2]\nhello"
