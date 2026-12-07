"""Evaluation set and custom scorer for Lab 9."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any


def load_eval_set(root: Path) -> list[dict[str, Any]]:
    """Questions with their type, expected facts and key numbers (evaluation/eval_set.json)."""
    return json.loads((Path(root) / "evaluation" / "eval_set.json").read_text(encoding="utf-8"))


def to_mlflow_data(eval_set: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Format expected by mlflow.genai.evaluate: inputs + expectations."""
    return [
        {
            "inputs": {"question": e["question"]},
            "expectations": {"expected_facts": e["expected_facts"], "key_numbers": e.get("key_numbers", [])},
        }
        for e in eval_set
    ]


def contains_key_numbers_check(outputs: Any, expectations: dict[str, Any]) -> bool:
    """Deterministic check: every key number of the question appears in the answer."""
    return all(n in str(outputs) for n in expectations.get("key_numbers", []))


def make_key_numbers_scorer():
    """The check above as an MLflow scorer (imported lazily so the module works without mlflow)."""
    from mlflow.genai.scorers import scorer

    @scorer
    def contains_key_numbers(outputs, expectations) -> bool:
        return contains_key_numbers_check(outputs, expectations)

    return contains_key_numbers
