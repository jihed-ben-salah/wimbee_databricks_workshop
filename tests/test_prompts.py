import pytest

from workshop.prompts import available_prompts, load_prompt

EXPECTED = {"analyst", "knowledge", "rag", "supervisor_v1", "supervisor_v2", "genie_instructions"}


def test_all_prompts_present():
    assert EXPECTED <= set(available_prompts())


@pytest.mark.parametrize("name", sorted(EXPECTED))
def test_prompt_not_empty(name):
    assert len(load_prompt(name)) > 50


def test_prompt_rules():
    assert "BOTH" in load_prompt("supervisor_v2")
    assert "read-only" in load_prompt("analyst")
    assert "No source found" in load_prompt("knowledge")


def test_unknown_prompt():
    with pytest.raises(FileNotFoundError):
        load_prompt("does_not_exist")
