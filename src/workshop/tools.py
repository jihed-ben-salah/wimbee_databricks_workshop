"""Analytics tools of the data analyst agent.

Each tool is a Unity Catalog SQL table function. Its definition lives in sql/<name>.sql;
its description for the language model is in ANALYST_TOOLS below.
The model never writes SQL: it only chooses a tool and its arguments, which are validated here
and passed to the function as SQL parameters.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

SQL_DIR = Path(__file__).resolve().parent / "sql"
MONTH = re.compile(r"^\d{4}-\d{2}$")

# name -> (description for the model, {parameter: description})
ANALYST_TOOLS: dict[str, tuple[str, dict[str, str]]] = {
    "revenue_by_period": (
        "Net revenue, orders and average order value for each month between two months.",
        {"start_month": "First month, YYYY-MM", "end_month": "Last month, YYYY-MM"},
    ),
    "top_products": (
        "Best-selling products by net revenue for one month.",
        {"target_month": "Month, YYYY-MM", "top_n": "Number of products (1-50)"},
    ),
    "revenue_change": (
        "Revenue change by product between two months; the 10 largest decreases first.",
        {"month_a": "Reference month, YYYY-MM", "month_b": "Month to compare, YYYY-MM"},
    ),
    "regional_breakdown": (
        "Net revenue, orders and average order value by region for one month.",
        {"target_month": "Month, YYYY-MM"},
    ),
}
INTEGER_PARAMS = {"top_n"}


# ---------------------------------------------------------------- Unity Catalog functions
def tool_names() -> list[str]:
    return list(ANALYST_TOOLS)


def load_sql(name: str, cs: str) -> str:
    """CREATE FUNCTION statement of a tool, for the schema `cs` (catalog.schema)."""
    return (SQL_DIR / f"{name}.sql").read_text(encoding="utf-8").format(cs=cs)


def create_tool_functions(spark, cs: str, names: list[str] | None = None) -> list[str]:
    """Create (or replace) the tool functions in `cs`. Returns the full names created."""
    created = []
    for name in names or tool_names():
        spark.sql(load_sql(name, cs))
        created.append(f"{cs}.{name}")
    return created


# ---------------------------------------------------------------- descriptions for the model
def tool_schema(name: str, description: str, params: dict[str, str]) -> dict[str, Any]:
    """OpenAI-compatible function description, as expected by Foundation Model API chat endpoints."""
    props = {p: {"type": "integer" if p in INTEGER_PARAMS else "string", "description": d} for p, d in params.items()}
    return {
        "type": "function",
        "function": {
            "name": name,
            "description": description,
            "parameters": {"type": "object", "properties": props, "required": list(params)},
        },
    }


def analyst_tool_schemas() -> list[dict[str, Any]]:
    return [tool_schema(n, d, p) for n, (d, p) in ANALYST_TOOLS.items()]


KNOWLEDGE_TOOL_SCHEMAS = [
    tool_schema(
        "search_documents",
        "Semantic search in the monthly sales reports and company policies.",
        {"query": "What to search for, in natural language"},
    )
]

SUPERVISOR_TOOL_SCHEMAS = [
    tool_schema(
        "ask_data_analyst", "Ask the data analyst agent a question about sales figures.", {"question": "The question"}
    ),
    tool_schema(
        "ask_knowledge_agent",
        "Ask the knowledge agent a question about policies or sales reports.",
        {"question": "The question"},
    ),
]


# ---------------------------------------------------------------- validation and execution
class ToolArgumentError(ValueError):
    """Raised when the model passes an invalid argument; the message is sent back to the model."""


def validate_args(name: str, args: dict[str, Any], max_rows: int = 50) -> dict[str, Any]:
    """Check and normalize the arguments of a tool call."""
    if name not in ANALYST_TOOLS:
        raise ToolArgumentError(f"Unknown tool {name!r}. Available tools: {tool_names()}")
    clean: dict[str, Any] = {}
    for param in ANALYST_TOOLS[name][1]:
        value = args.get(param)
        if param in INTEGER_PARAMS:
            try:
                clean[param] = max(1, min(int(value if value is not None else 5), max_rows))
            except (TypeError, ValueError) as e:
                raise ToolArgumentError(f"{param} must be an integer, got {value!r}") from e
        elif value is None or not MONTH.match(str(value)):
            raise ToolArgumentError(f"Invalid value for {param}: {value!r}. Use the format YYYY-MM.")
        else:
            clean[param] = str(value)
    return clean


def tool_call_sql(cs: str, name: str, params: list[str]) -> str:
    """SELECT statement calling a tool function with named SQL parameters."""
    return f"SELECT * FROM {cs}.{name}({', '.join(':' + p for p in params)})"


SqlRunner = Callable[[str, dict[str, Any]], list[dict[str, Any]]]


def spark_runner(spark, max_rows: int = 50) -> SqlRunner:
    """Run parameterized SQL with a SparkSession (inside a notebook)."""

    def run(statement: str, args: dict[str, Any]) -> list[dict[str, Any]]:
        return [r.asDict() for r in spark.sql(statement, args=args).limit(max_rows).collect()]

    return run


def warehouse_runner(workspace_client, warehouse_id: str, max_rows: int = 50) -> SqlRunner:
    """Run parameterized SQL on a SQL warehouse (outside a notebook, for example in a deployed agent)."""
    from databricks.sdk.service.sql import StatementParameterListItem

    def run(statement: str, args: dict[str, Any]) -> list[dict[str, Any]]:
        params = [
            StatementParameterListItem(name=k, value=str(v), type="INT" if isinstance(v, int) else "STRING")
            for k, v in args.items()
        ]
        resp = workspace_client.statement_execution.execute_statement(
            warehouse_id=warehouse_id, statement=statement, wait_timeout="30s", row_limit=max_rows, parameters=params
        )
        cols = [c.name for c in resp.manifest.schema.columns]
        return [dict(zip(cols, row, strict=False)) for row in (resp.result.data_array or [])]

    return run


def run_tool(runner: SqlRunner, cs: str, name: str, args: dict[str, Any], max_rows: int = 50) -> str:
    """Validate the arguments, run the tool function and return its rows as JSON (or an error message)."""
    try:
        clean = validate_args(name, args, max_rows)
    except ToolArgumentError as e:
        return str(e)
    rows = runner(tool_call_sql(cs, name, list(clean)), clean)
    return json.dumps(rows[:max_rows], default=str)
