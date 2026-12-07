"""Prompts are stored as Markdown files in prompt_files/, one file per prompt.

Edit a prompt by editing its file; every notebook and the deployed agent pick up the change.
"""

from __future__ import annotations

from pathlib import Path

PROMPT_DIR = Path(__file__).resolve().parent / "prompt_files"


def available_prompts() -> list[str]:
    return sorted(p.stem for p in PROMPT_DIR.glob("*.md"))


def load_prompt(name: str) -> str:
    """Return the text of prompt_files/<name>.md."""
    path = PROMPT_DIR / f"{name}.md"
    if not path.exists():
        raise FileNotFoundError(f"Unknown prompt '{name}'. Available: {available_prompts()}")
    return path.read_text(encoding="utf-8").strip()
