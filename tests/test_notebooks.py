"""Static checks of the Databricks notebooks of the package."""

import ast
import re

import pytest
from conftest import ROOT

NOTEBOOK_DIRS = ["00_setup", "labs", "solutions", "pipeline"]
NOTEBOOKS = sorted(
    p
    for d in NOTEBOOK_DIRS
    for p in (ROOT / d).glob("*.py")
    if p.read_text(encoding="utf-8").startswith("# Databricks notebook source")
)
LABS = sorted((ROOT / "labs").glob("lab*.py"))


def test_notebooks_found():
    assert len(LABS) == 10
    assert len(NOTEBOOKS) >= 28


@pytest.mark.parametrize("path", NOTEBOOKS, ids=lambda p: f"{p.parent.name}/{p.name}")
def test_notebook_is_valid_python(path):
    ast.parse(path.read_text(encoding="utf-8"))


@pytest.mark.parametrize("path", NOTEBOOKS, ids=lambda p: f"{p.parent.name}/{p.name}")
def test_no_hard_coded_names(path):
    text = path.read_text(encoding="utf-8")
    assert "%run" not in text, "notebooks import the workshop package instead of %run"
    assert "/Volumes/wimbee_dbx_workshop" not in text, "volume paths come from workshop.toml"
    assert "databricks-claude" not in text and "databricks-gte" not in text, "model names come from workshop.toml"


@pytest.mark.parametrize("path", LABS, ids=lambda p: p.name)
def test_lab_structure(path):
    text = path.read_text(encoding="utf-8")
    solution = (ROOT / "solutions" / path.name).read_text(encoding="utf-8")
    assert "from workshop.core import setup" in text and "ws = setup(spark, dbutils)" in text
    assert "ws.check_lab(" in text, "every lab ends with a check"
    assert "TODO-BEGIN" not in text and "TODO-END" not in text and "TODO-" not in solution
    if "6b" not in path.name:
        assert "# TODO:" in text
    # the participant and solution versions have the same cells
    assert text.count("# COMMAND ----------") == solution.count("# COMMAND ----------") + 1


def test_prompts_not_inlined():
    """Agent prompts live in src/workshop/prompt_files, not in notebooks."""
    for path in LABS:
        text = path.read_text(encoding="utf-8")
        assert not re.search(r'PROMPT\s*=\s*"""', text), f"inline prompt in {path.name}"
