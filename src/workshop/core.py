"""Entry point of the workshop package (a namespace package: no __init__.py, so it survives any upload method).

Every notebook starts with:

    from workshop.core import setup
    ws = setup(spark, dbutils)

`ws` gives the settings (ws.catalog, ws.schema, ws.raw_dir, ws.chat_model, ...) and helpers
(ws.restore_checkpoint(n), ws.check_lab(n), ws.create_tool_functions()).
"""

from __future__ import annotations

from pathlib import Path

from workshop.settings import Settings, load_settings, schema_for_user

__all__ = ["Workshop", "setup", "Settings", "load_settings", "schema_for_user"]
__version__ = "2.0.0"


class Workshop:
    """Settings + helpers for one participant (or for the solution schema)."""

    def __init__(self, spark, dbutils, settings: Settings):
        self.spark, self.dbutils, self.settings = spark, dbutils, settings

    def __getattr__(self, name):  # ws.catalog, ws.schema, ws.raw_dir, ... come from the settings
        return getattr(self.settings, name)

    def restore_checkpoint(self, lab: int | str) -> None:
        from workshop.checkpoints import restore_checkpoint

        restore_checkpoint(self.spark, self.settings, lab)

    def check_lab(self, lab: int | str, **kwargs) -> bool:
        from workshop.checks import Checker

        return Checker(self.spark, self.dbutils, self.settings).run(lab, **kwargs)

    def create_tool_functions(self, names: list[str] | None = None) -> list[str]:
        from workshop.tools import create_tool_functions

        return create_tool_functions(self.spark, self.settings.cs, names)

    def __repr__(self) -> str:
        return f"Workshop(catalog={self.catalog!r}, schema={self.schema!r})"


def setup(spark, dbutils, root: str | Path | None = None, use_schema: bool = True) -> Workshop:
    """Load the settings, work out the participant's schema and make it the current schema.

    The schema is the `schema` widget if it is filled (the facilitator uses "solution"),
    otherwise it is derived from the current user's email.
    """
    dbutils.widgets.text("schema", "", "Schema (leave empty = your own)")
    user = spark.sql("SELECT current_user()").first()[0]
    schema = dbutils.widgets.get("schema").strip() or schema_for_user(user)
    settings = load_settings(schema, root)
    if use_schema:
        spark.sql(f"USE CATALOG {settings.catalog}")
        try:
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS {settings.cs}")
        except Exception:  # participants may not be allowed to create schemas; the facilitator created it
            pass
        spark.sql(f"USE SCHEMA {settings.schema}")
    print(f"User: {user}\nWorking in: {settings.cs}")
    return Workshop(spark, dbutils, settings)
