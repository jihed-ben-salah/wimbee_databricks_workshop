"""The multi-agent Enterprise Analytics Assistant.

    supervisor --(ask_data_analyst)----> data analyst agent --> Unity Catalog tool functions (tools.py)
               --(ask_knowledge_agent)--> knowledge agent ----> AI Search index (retrieval.py)

Prompts come from prompt_files/*.md, tool descriptions from tools.py, settings from workshop.toml.
Lab 8 rebuilds this logic by hand for teaching; Lab 9 and the deployed agent use this module.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

import mlflow
from mlflow.entities import SpanType

from workshop import tools
from workshop.prompts import load_prompt
from workshop.retrieval import DocumentSearch
from workshop.settings import Settings

Executor = Callable[[str, dict[str, Any]], str]


def run_agent(
    llm,
    model: str,
    system_prompt: str,
    tool_schemas: list[dict],
    execute: Executor,
    question: str,
    max_steps: int = 6,
    max_tokens: int = 1500,
) -> str:
    """The agent loop: the model reasons, asks for tools, reads their results, and repeats until it answers."""
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": question},
    ]
    for _ in range(max_steps):
        resp = llm.chat.completions.create(
            model=model, messages=messages, tools=tool_schemas, max_tokens=max_tokens, temperature=0
        )
        msg = resp.choices[0].message
        if not msg.tool_calls:
            return msg.content or ""
        messages.append(
            {"role": "assistant", "content": msg.content, "tool_calls": [tc.model_dump() for tc in msg.tool_calls]}
        )
        for tc in msg.tool_calls:
            try:
                result = execute(tc.function.name, json.loads(tc.function.arguments or "{}"))
            except Exception as e:  # report tool errors to the model instead of crashing
                result = f"Tool error: {e}"
            messages.append({"role": "tool", "tool_call_id": tc.id, "content": result})
    return "I could not finish the answer within the allowed number of steps."


class WorkshopAgents:
    """Supervisor + data analyst agent + knowledge agent.

    Pass `spark=` inside a notebook, or `warehouse_id=` outside a notebook (deployed agent).
    """

    def __init__(
        self,
        settings: Settings,
        spark=None,
        warehouse_id: str | None = None,
        supervisor_prompt: str = "supervisor_v2",
        doc_index: str | None = None,
        llm=None,
        runner: tools.SqlRunner | None = None,
    ):
        if runner is None and spark is None and warehouse_id is None:
            raise ValueError("Pass spark= (notebook), warehouse_id= (deployed agent) or runner=")
        self.s = settings
        self.supervisor_prompt = load_prompt(supervisor_prompt)
        self.analyst_prompt = load_prompt("analyst")
        self.knowledge_prompt = load_prompt("knowledge")
        w = None
        if llm is None or (runner is None and spark is None):
            from databricks.sdk import WorkspaceClient

            w = WorkspaceClient()
        self.llm = llm or w.serving_endpoints.get_open_ai_client()
        if runner is None:
            runner = (
                tools.spark_runner(spark, settings.max_rows)
                if spark is not None
                else tools.warehouse_runner(w, warehouse_id, settings.max_rows)
            )
        self.runner = runner
        self.search = DocumentSearch(settings.ai_search_endpoint, doc_index or settings.doc_index)

    # ------------------------------------------------------------ tools
    def run_analyst_tool(self, name: str, args: dict[str, Any]) -> str:
        with mlflow.start_span(name=f"uc_function.{name}", span_type=SpanType.TOOL) as span:
            span.set_inputs(args)
            result = tools.run_tool(self.runner, self.s.cs, name, args, self.s.max_rows)
            span.set_outputs(result)
        return result

    def search_documents(self, query: str) -> str:
        with mlflow.start_span(name="ai_search.similarity_search", span_type=SpanType.RETRIEVER) as span:
            span.set_inputs({"query": query})
            rows = self.search.search(query)
            span.set_outputs(rows)
        return json.dumps(rows)

    def _run(self, system: str, schemas: list[dict], execute: Executor, question: str, max_steps: int) -> str:
        return run_agent(
            self.llm,
            self.s.chat_model,
            system,
            schemas,
            execute,
            question,
            max_steps=max_steps,
            max_tokens=self.s.max_tokens,
        )

    # ------------------------------------------------------------ agents
    @mlflow.trace(name="data_analyst_agent", span_type=SpanType.AGENT)
    def data_analyst(self, question: str) -> str:
        return self._run(
            self.analyst_prompt, tools.analyst_tool_schemas(), self.run_analyst_tool, question, self.s.max_steps
        )

    @mlflow.trace(name="knowledge_agent", span_type=SpanType.AGENT)
    def knowledge(self, question: str) -> str:
        return self._run(
            self.knowledge_prompt,
            tools.KNOWLEDGE_TOOL_SCHEMAS,
            lambda _name, args: self.search_documents(args["query"]),
            question,
            self.s.max_steps,
        )

    def _route(self, name: str, args: dict[str, Any]) -> str:
        if name == "ask_data_analyst":
            return self.data_analyst(args["question"])
        if name == "ask_knowledge_agent":
            return self.knowledge(args["question"])
        return f"Unknown agent {name}"

    @mlflow.trace(name="supervisor", span_type=SpanType.AGENT)
    def ask(self, question: str) -> str:
        return self._run(
            self.supervisor_prompt, tools.SUPERVISOR_TOOL_SCHEMAS, self._route, question, self.s.supervisor_max_steps
        )
