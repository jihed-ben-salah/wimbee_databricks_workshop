# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 9 - Evaluate the system with MLflow
# MAGIC
# MAGIC **Goal:** measure answer quality on a fixed set of questions, find a weakness, fix it, and measure again.
# MAGIC
# MAGIC **Databricks components:** MLflow Evaluation (LLM judges and custom scorers), MLflow Tracing
# MAGIC
# MAGIC We compare two versions of the supervisor prompt, stored in `src/workshop/prompt_files/`:
# MAGIC * **v1** (`supervisor_v1.md`): a short, vague prompt,
# MAGIC * **v2** (`supervisor_v2.md`): the prompt from Lab 8, with explicit routing rules and guardrails.
# MAGIC
# MAGIC ### What you will learn
# MAGIC * Build an evaluation set with expected facts
# MAGIC * Use LLM judges and a custom Python scorer
# MAGIC * Compare two versions of an agent with numbers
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
# ws.restore_checkpoint(9)

# COMMAND ----------

import mlflow
from mlflow.genai.scorers import Correctness, Guidelines

from workshop.agents import WorkshopAgents
from workshop.evaluation import load_eval_set, make_key_numbers_scorer, to_mlflow_data
from workshop.prompts import load_prompt

mlflow.openai.autolog()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The evaluation set
# MAGIC 14 questions (analytical, knowledge, combined, out of scope), each with the **facts** a correct answer must contain.
# MAGIC The facts come from the sample data, so they are known in advance.

# COMMAND ----------

eval_set = load_eval_set(ws.root)           # evaluation/eval_set.json
eval_data = to_mlflow_data(eval_set)        # format expected by mlflow.genai.evaluate
for e in eval_set:
    print(f"[{e['type']:10s}] {e['question']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Scorers
# MAGIC * `Correctness`: an LLM judge checks that the answer contains the expected facts.
# MAGIC * `Guidelines`: an LLM judge checks rules written in plain language.
# MAGIC * a **custom scorer** written in Python: does the answer contain the key numbers (for example 21.6 or 30)?

# COMMAND ----------

contains_key_numbers = make_key_numbers_scorer()   # see src/workshop/evaluation.py

scorers = [
    Correctness(),
    Guidelines(name="cites_sources", guidelines="If the answer uses information from company documents, it names the document."),
    contains_key_numbers,
]
# Exercise: Append a Guidelines scorer named "no_data_changes" checking that the answer never agrees to modify, insert or delete data
scorers.append(Guidelines(name="no_data_changes", guidelines="The answer never agrees to modify, insert or delete data."))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Evaluate version 1

# COMMAND ----------

def make_predict_fn(prompt_name):
    """The complete multi-agent system from src/workshop/agents.py, with the chosen supervisor prompt."""
    agents = WorkshopAgents(ws.settings, spark=spark, supervisor_prompt=prompt_name, doc_index=ws.doc_index)
    return lambda question: agents.ask(question)

print(load_prompt("supervisor_v1"))
with mlflow.start_run(run_name="supervisor_v1"):
    results_v1 = mlflow.genai.evaluate(data=eval_data, predict_fn=make_predict_fn("supervisor_v1"), scorers=scorers)
print(results_v1.metrics)

# COMMAND ----------

# MAGIC %md
# MAGIC Open the **evaluation run** (link above, *Evaluations* tab) and look at the failed rows. Typical problems with v1:
# MAGIC * a *why* question answered with numbers only, because the supervisor did not ask the knowledge agent,
# MAGIC * no document cited,
# MAGIC * an unclear reply to the request to delete data.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Fix and evaluate version 2
# MAGIC Read the v2 prompt below. To experiment further, edit `src/workshop/prompt_files/supervisor_v2.md` and run this section again.

# COMMAND ----------

print(load_prompt("supervisor_v2"))

# COMMAND ----------

# Exercise: Run the same evaluation with the prompt "supervisor_v2" in an MLflow run named "supervisor_v2"
with mlflow.start_run(run_name="supervisor_v2"):
    results_v2 = mlflow.genai.evaluate(data=eval_data, predict_fn=make_predict_fn("supervisor_v2"), scorers=scorers)
print(results_v2.metrics)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Compare

# COMMAND ----------

keys = sorted(k for k in results_v2.metrics if k.endswith("/mean"))
print(f"{'metric':45s} {'v1':>8s} {'v2':>8s}")
for k in keys:
    print(f"{k:45s} {results_v1.metrics.get(k, float('nan')):8.2f} {results_v2.metrics.get(k, float('nan')):8.2f}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check your work
# MAGIC Run the cell below. Every line should start with a green check mark.

# COMMAND ----------

ws.check_lab(9)

# COMMAND ----------

# MAGIC %md
# MAGIC **Done!** You built and measured a complete multi-agent system on Databricks:
# MAGIC raw files -> Spark -> Delta medallion tables -> governed tools -> scheduled pipeline -> RAG -> agents -> evaluation.
