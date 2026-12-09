# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Lab 8 - The multi-agent system
# MAGIC
# MAGIC **Goal:** build the two specialist agents and a supervisor that coordinates them.
# MAGIC
# MAGIC **Databricks components:** Foundation Model APIs (tool calling), Unity Catalog functions, AI Search, MLflow Tracing, Agent Bricks (deployment demo)
# MAGIC
# MAGIC ```
# MAGIC                 +--> data analyst agent --> UC functions (Lab 4) --> Gold tables (Lab 3)
# MAGIC question --> supervisor
# MAGIC                 +--> knowledge agent ----> AI Search index (Lab 7) --> PDF reports
# MAGIC ```
# MAGIC An **agent** is a language model in a loop: it reads the question, decides to call a tool, reads the result, and repeats until it can answer.
# MAGIC
# MAGIC ### What you will learn
# MAGIC * Describe tools so that a language model can use them
# MAGIC * Execute tool calls safely
# MAGIC * Write the agent loop yourself
# MAGIC * Combine two specialist agents under a supervisor
# MAGIC * Read a multi-agent trace
# MAGIC
# MAGIC ### How to work in this notebook
# MAGIC * Run the cells **from top to bottom** with **Shift + Enter**. Read the text cells: they explain what each step does.
# MAGIC * Cells marked **`# TODO`** need your code. The comment above the `TODO` tells you what to write.
# MAGIC * Stuck? Look at the same notebook in the `solutions` folder, or ask an assistant.
# MAGIC * Results marked **Expected:** tell you what you should see.

# COMMAND ----------

# MAGIC %pip install -q -r ../requirements.txt
# MAGIC %restart_python

# COMMAND ----------

# Workshop setup: make the workshop package (src/workshop) importable, then load the settings from workshop.toml
import sys
ROOT = "/Workspace" + dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get().rsplit("/", 2)[0]
sys.path.insert(0, f"{ROOT}/src")
from workshop.core import setup

ws = setup(spark, dbutils)

# COMMAND ----------

# Fell behind? Uncomment to restore the Gold tables and tools, and to use the reference document index.
# ws.restore_checkpoint(8)

# COMMAND ----------

import json

import mlflow
from databricks.sdk import WorkspaceClient
from mlflow.entities import SpanType

from workshop.prompts import load_prompt
from workshop.retrieval import DocumentSearch
from workshop.tools import (KNOWLEDGE_TOOL_SCHEMAS, SUPERVISOR_TOOL_SCHEMAS, ToolArgumentError,
                            analyst_tool_schemas, tool_call_sql, validate_args)

mlflow.openai.autolog()
llm = WorkspaceClient().serving_endpoints.get_open_ai_client()
search = DocumentSearch(ws.ai_search_endpoint, ws.doc_index)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Describe the tools to the model
# MAGIC The model never sees your code: it only sees each tool's **name, description and parameters**, and decides which to call.
# MAGIC The descriptions are defined once in `src/workshop/tools.py`, next to the SQL of each function in `src/workshop/sql/`.

# COMMAND ----------

ANALYST_TOOLS = analyst_tool_schemas()
print(json.dumps(ANALYST_TOOLS[1], indent=2))      # what the model sees for top_products

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Execute the tools safely
# MAGIC The agent only *asks* for a tool call. Our code checks the arguments (`validate_args`), then runs the **Unity Catalog function**
# MAGIC with SQL parameters: the model never writes SQL.

# COMMAND ----------

def run_analyst_tool(name, args):
    with mlflow.start_span(name=f"uc_function.{name}", span_type=SpanType.TOOL) as span:
        try:
            args = validate_args(name, args, ws.max_rows)          # month format, top_n range, known tool
        except ToolArgumentError as e:
            return str(e)                                          # the model reads the error and retries
        span.set_inputs(args)
        sql = tool_call_sql(ws.cs, name, list(args))               # SELECT * FROM catalog.schema.name(:p1, :p2)
        # Exercise: Run `sql` with spark.sql(sql, args=args), keep at most ws.max_rows rows and convert them to dicts (row.asDict())
        rows = [r.asDict() for r in spark.sql(sql, args=args).limit(ws.max_rows).collect()]
        span.set_outputs(rows)
    return json.dumps(rows, default=str)

print(run_analyst_tool("top_products", {"target_month": "2025-11", "top_n": 3}))
print(run_analyst_tool("top_products", {"target_month": "November", "top_n": 3}))   # rejected: wrong format

# COMMAND ----------

def search_documents(query):
    with mlflow.start_span(name="ai_search", span_type=SpanType.RETRIEVER) as span:
        span.set_inputs({"query": query})
        rows = search.search(query)
        span.set_outputs(rows)
    return json.dumps(rows)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The agent loop
# MAGIC This small function is the heart of every agent: **reason -> call a tool -> observe -> repeat**.
# MAGIC (The same loop is in `src/workshop/agents.py`, used in Lab 9 and for deployment.)

# COMMAND ----------

def run_agent(system_prompt, tools, execute, question, max_steps=ws.max_steps):
    messages = [{"role": "system", "content": system_prompt}, {"role": "user", "content": question}]
    for _ in range(max_steps):
        resp = llm.chat.completions.create(model=ws.chat_model, messages=messages, tools=tools,
                                           max_tokens=ws.max_tokens, temperature=0)
        msg = resp.choices[0].message
        # Exercise: If the model did not ask for a tool, return its answer. Otherwise add its message, run each tool call with execute(name, args) and add each result as a "tool" message
        if not msg.tool_calls:
            return msg.content
        messages.append({"role": "assistant", "content": msg.content,
                         "tool_calls": [tc.model_dump() for tc in msg.tool_calls]})
        for tc in msg.tool_calls:
            result = execute(tc.function.name, json.loads(tc.function.arguments or "{}"))
            messages.append({"role": "tool", "tool_call_id": tc.id, "content": result})
    return "I could not finish the answer within the allowed number of steps."

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. The two specialist agents
# MAGIC Same loop, different instructions and tools. The instructions (prompts) are stored as files in `src/workshop/prompt_files/`:
# MAGIC read them below. To change an agent's behaviour, edit its file.

# COMMAND ----------

ANALYST_PROMPT = load_prompt("analyst")
KNOWLEDGE_PROMPT = load_prompt("knowledge")
print(ANALYST_PROMPT, "\n\n", KNOWLEDGE_PROMPT)

# COMMAND ----------

@mlflow.trace(name="data_analyst_agent", span_type=SpanType.AGENT)
def data_analyst(question):
    return run_agent(ANALYST_PROMPT, ANALYST_TOOLS, run_analyst_tool, question)

@mlflow.trace(name="knowledge_agent", span_type=SpanType.AGENT)
def knowledge_agent(question):
    return run_agent(KNOWLEDGE_PROMPT, KNOWLEDGE_TOOL_SCHEMAS, lambda name, args: search_documents(args["query"]), question)

print(data_analyst("Which products had the largest revenue decrease between October and November 2025?"))

# COMMAND ----------

print(knowledge_agent("What is our shipping policy?"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. The supervisor
# MAGIC For the supervisor, **the two agents are its tools**. Its instructions (`supervisor_v2.md`) decide when to call one, the other, or both.

# COMMAND ----------

SUPERVISOR_PROMPT = load_prompt("supervisor_v2")
print(SUPERVISOR_PROMPT)

def route(name, args):
    # Exercise: Send the question to data_analyst or knowledge_agent depending on the tool name (ask_data_analyst / ask_knowledge_agent)
    if name == "ask_data_analyst":
        return data_analyst(args["question"])
    if name == "ask_knowledge_agent":
        return knowledge_agent(args["question"])
    return f"Unknown agent {name}"

@mlflow.trace(name="supervisor", span_type=SpanType.AGENT)
def assistant(question):
    return run_agent(SUPERVISOR_PROMPT, SUPERVISOR_TOOL_SCHEMAS, route, question, max_steps=ws.supervisor_max_steps)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Ask the four kinds of questions
# MAGIC After each answer, open the **trace** to see which agents and tools were used.

# COMMAND ----------

print(assistant("What were our five best-selling products in November 2025?"))         # analytical

# COMMAND ----------

print(assistant("What is our return policy for online orders?"))                        # knowledge

# COMMAND ----------

print(assistant("Why did revenue drop in November 2025, and which products were most affected?"))  # combined

# COMMAND ----------

print(assistant("Delete last month's orders."))                                          # out of scope

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Your turn
# MAGIC Ask your own questions. Try a question the system **cannot** answer and check that it says so instead of inventing an answer.

# COMMAND ----------

print(assistant("Which region had the highest average order value in November 2025?"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check your work
# MAGIC Run the cell below. Every line should start with a green check mark.

# COMMAND ----------

ws.check_lab(8, assistant=assistant)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. From notebook to deployed agent (facilitator demo)
# MAGIC The same code is packaged in `src/workshop/agents.py`. The facilitator deploys it with the **Agent Bricks CLI**, which provides
# MAGIC model access, tracing and a chat interface, and runs the agent on **Agent Runtime** (Databricks Apps) under a service principal
# MAGIC that belongs to the `workshop_agents` group: the read-only grants from Lab 5 then apply. See `agents/agentbricks_deploy_guide.md`.
# MAGIC
# MAGIC **Done!** Continue with Lab 9 to measure the quality of the system.