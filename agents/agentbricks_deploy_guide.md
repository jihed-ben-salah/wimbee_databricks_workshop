# Deploying the assistant with the Agent Bricks CLI (facilitator demo)

This guide turns the notebook agents into a deployed agent with a chat interface. It is a **facilitator demo**, not a participant lab:
the Agent Bricks CLI runs in a terminal on your computer and is in **Beta**, so test it before the workshop.

> Product names and commands change often. Check the current documentation first:
> Databricks docs > Agents > *Agent Bricks quickstart* and *Agent Bricks CLI*.

## What you need

* The Databricks CLI installed and on your path, and Python 3.10 or later with pip.
* The Agent Bricks CLI: `pip install databricks-agentbricks`.
* The reference solution built in the `solution` schema (`00_setup/02_build_solution`).
* The model and endpoint names in `workshop.toml`.
* A running SQL warehouse: outside a notebook there is no Spark session, so the analyst agent runs its Unity Catalog functions through the warehouse (`warehouse_id=` in `WorkshopAgents`).

## Steps

1. **Authenticate**
   ```bash
   databricks auth login --host https://<your-workspace-url> --profile workshop
   ```
2. **Create a project from a template.** Use `agentbricks init` and choose the plain Python / OpenAI Agents SDK template
   (or LangGraph). The project contains the agent entry point, an `agent.toml` file and a chat UI.
3. **Add the workshop code.** Copy the `src/workshop` package and `workshop.toml` into the project, and call the
   assistant from the template's entry point:
   ```python
   from workshop.agents import WorkshopAgents
   from workshop.settings import load_settings

   settings = load_settings(schema="solution")          # names come from workshop.toml
   agents = WorkshopAgents(settings, warehouse_id="<sql-warehouse-id>")

   def answer(question: str) -> str:
       return agents.ask(question)
   ```
   Add the packages of `requirements.txt` to the project's dependencies. Prompts stay in `src/workshop/prompt_files/`:
   the deployed agent uses exactly the prompts you evaluated in Lab 9.
4. **Declare the resources** the agent uses in `agent.toml`: the chat model endpoint, the SQL warehouse, the four Unity Catalog
   functions, the Gold tables and the AI Search index. The CLI grants the agent's service principal access to them.
5. **Test locally:** `agentbricks dev` runs the agent on your machine against Databricks model serving.
6. **Deploy:** `agentbricks deploy` provisions the resources and rolls the agent out to Agent Runtime on Databricks Apps.
   It prints the URL of the deployed agent and its chat interface.
7. **Apply the governance from Lab 5:** add the agent's service principal to the `workshop_agents` group. It can then read
   the Gold tables and execute the tools, and nothing else. Show that asking it to delete data fails twice: the prompt refuses,
   and Unity Catalog would block the write anyway.

## Demo script

1. Open the chat interface and ask the four demonstration questions (analytical, knowledge, combined, out of scope).
2. Open the MLflow experiment of the deployed agent and show the trace of the combined question.
3. Show the service principal in *Catalog > solution > gold_monthly_revenue > Permissions*.

## Fallback

If the CLI is not available or fails, run the same demo from `solutions/lab08_multi_agent` in the `solution` schema:
the agent logic, the traces and the governance story are identical; only the hosting differs.
