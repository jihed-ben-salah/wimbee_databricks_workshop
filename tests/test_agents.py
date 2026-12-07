"""Agent loop and multi-agent routing, tested with a scripted fake model (no Databricks needed)."""

import json
import types

import pytest

pytest.importorskip("mlflow")

from workshop.agents import WorkshopAgents, run_agent  # noqa: E402


class ToolCall:
    def __init__(self, call_id, name, args):
        self.id = call_id
        self.function = types.SimpleNamespace(name=name, arguments=json.dumps(args))

    def model_dump(self):
        return {
            "id": self.id,
            "type": "function",
            "function": {"name": self.function.name, "arguments": self.function.arguments},
        }


def fake_llm(script):
    """A model that replays a list of (tool_calls, content) responses and records the messages it receives."""
    steps = iter(script)
    seen = []

    def create(**kwargs):
        seen.append(kwargs["messages"])
        tool_calls, content = next(steps)
        message = types.SimpleNamespace(content=content, tool_calls=tool_calls)
        return types.SimpleNamespace(choices=[types.SimpleNamespace(message=message)])

    llm = types.SimpleNamespace(chat=types.SimpleNamespace(completions=types.SimpleNamespace(create=create)))
    return llm, seen


def test_run_agent_calls_tool_then_answers():
    llm, seen = fake_llm([([ToolCall("1", "echo", {"x": 1})], None), (None, "done")])
    answer = run_agent(llm, "m", "system", [], lambda name, args: f"{name}:{args['x']}", "question")
    assert answer == "done"
    assert seen[1][-1] == {"role": "tool", "tool_call_id": "1", "content": "echo:1"}


def test_run_agent_reports_tool_errors():
    llm, seen = fake_llm([([ToolCall("1", "boom", {})], None), (None, "recovered")])

    def execute(name, args):
        raise RuntimeError("table not found")

    assert run_agent(llm, "m", "s", [], execute, "q") == "recovered"
    assert "Tool error: table not found" in seen[1][-1]["content"]


def test_run_agent_step_limit():
    llm, _ = fake_llm([([ToolCall(str(i), "t", {})], None) for i in range(3)])
    assert "could not finish" in run_agent(llm, "m", "s", [], lambda n, a: "x", "q", max_steps=3)


def test_supervisor_routes_to_both_agents(settings):
    llm, _ = fake_llm(
        [
            (
                [
                    ToolCall("s1", "ask_data_analyst", {"question": "what changed?"}),
                    ToolCall("s2", "ask_knowledge_agent", {"question": "why?"}),
                ],
                None,
            ),  # supervisor
            ([ToolCall("a1", "revenue_change", {"month_a": "2025-10", "month_b": "2025-11"})], None),  # analyst
            (None, "Outdoor fell 57%"),  # analyst answer
            ([ToolCall("k1", "search_documents", {"query": "November"})], None),  # knowledge agent
            (None, "Stock-out at Alpine Gear Co. (sales_report_2025_11.pdf, 1)"),  # knowledge answer
            (None, "Revenue fell 21.6% because of the Alpine Gear Co. stock-out."),  # final answer
        ]
    )
    runner_calls = []

    def runner(statement, args):
        runner_calls.append(statement)
        return [{"product_name": "Trail Backpack 30L", "change": -38010.69}]

    agents = WorkshopAgents(settings, llm=llm, runner=runner)
    agents.search.search = lambda query, num_results=None: [
        {"doc_name": "r.pdf", "page": 1, "text": "fire", "score": 1}
    ]
    answer = agents.ask("Why did revenue drop in November 2025?")
    assert "21.6%" in answer
    assert runner_calls == ["SELECT * FROM wimbee_dbx_workshop.tester.revenue_change(:month_a, :month_b)"]


def test_requires_a_way_to_run_sql(settings):
    llm, _ = fake_llm([])
    with pytest.raises(ValueError):
        WorkshopAgents(settings, llm=llm)
