"""Workshop settings, read from workshop.toml at the root of the package."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

try:  # Python 3.11+ (serverless environment 2 and later)
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - older environments
    try:
        import tomli as tomllib
    except ModuleNotFoundError as e:
        raise ModuleNotFoundError(
            "Reading workshop.toml needs Python 3.11+. Select a recent serverless environment "
            "(notebook side panel > Environment) or run: %pip install tomli"
        ) from e

DEFAULT_ROOT = Path(__file__).resolve().parents[2]


def schema_for_user(email: str) -> str:
    """Personal schema name derived from an email address: jane.doe@wimbeetech.com -> jane_doe."""
    return re.sub(r"[^a-z0-9_]", "_", email.split("@")[0].lower())


@dataclass
class Settings:
    """All names used by the workshop. `schema` is the participant's personal schema."""

    root: Path
    catalog: str
    shared_schema: str
    solution_schema: str
    schema: str
    participants_group: str
    agents_group: str
    chat_model: str
    embedding_model: str
    ai_search_endpoint: str
    max_steps: int = 6
    supervisor_max_steps: int = 5
    max_tokens: int = 1500
    max_rows: int = 50
    doc_index: str = field(init=False)

    def __post_init__(self) -> None:
        self.doc_index = f"{self.catalog}.{self.schema}.doc_chunks_index"

    @property
    def cs(self) -> str:
        """Fully qualified schema: catalog.schema."""
        return f"{self.catalog}.{self.schema}"

    @property
    def raw_dir(self) -> str:
        return f"/Volumes/{self.catalog}/{self.shared_schema}/raw"

    @property
    def docs_dir(self) -> str:
        return f"/Volumes/{self.catalog}/{self.shared_schema}/docs"

    @property
    def landing_dir(self) -> str:
        return f"/Volumes/{self.catalog}/{self.schema}/landing"

    @property
    def solution_doc_index(self) -> str:
        return f"{self.catalog}.{self.solution_schema}.doc_chunks_index"


def load_settings(schema: str, root: Path | str | None = None) -> Settings:
    """Read workshop.toml and return the settings for the given schema."""
    root = Path(root) if root else DEFAULT_ROOT
    with open(root / "workshop.toml", "rb") as f:
        cfg = tomllib.load(f)
    uc, groups, models, agents = cfg["unity_catalog"], cfg["groups"], cfg["models"], cfg.get("agents", {})
    return Settings(
        root=root,
        catalog=uc["catalog"],
        shared_schema=uc["shared_schema"],
        solution_schema=uc["solution_schema"],
        schema=schema,
        participants_group=groups["participants"],
        agents_group=groups["agents"],
        chat_model=models["chat"],
        embedding_model=models["embedding"],
        ai_search_endpoint=cfg["ai_search"]["endpoint"],
        max_steps=agents.get("max_steps", 6),
        supervisor_max_steps=agents.get("supervisor_max_steps", 5),
        max_tokens=agents.get("max_tokens", 1500),
        max_rows=agents.get("max_rows", 50),
    )
