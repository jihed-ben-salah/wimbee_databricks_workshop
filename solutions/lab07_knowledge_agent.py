# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Lab 7 - The knowledge agent: retrieval-augmented generation (RAG)
# MAGIC
# MAGIC **Goal:** make the company documents searchable by meaning, then answer questions from them **with citations**.
# MAGIC
# MAGIC **Databricks components:** Volumes, Delta Lake, AI Search (Vector Search), Foundation Model APIs, AI Functions (ai_summarize, ai_query), MLflow Tracing
# MAGIC
# MAGIC ```
# MAGIC Indexing:   PDFs in a volume -> extract text -> chunks (Delta table) -> embeddings -> AI Search index
# MAGIC Answering:  question -> retrieve top chunks -> LLM with the chunks as context -> answer + sources
# MAGIC ```
# MAGIC
# MAGIC ### What you will learn
# MAGIC * Extract and chunk text from PDF files
# MAGIC * Store chunks in a Delta table and index them with AI Search
# MAGIC * Run a semantic search
# MAGIC * Generate a grounded answer with citations
# MAGIC * Enrich rows with a model directly from SQL (AI Functions)
# MAGIC * Inspect the steps with MLflow traces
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

import json, time
import mlflow
from pypdf import PdfReader
from pyspark.sql import functions as F

mlflow.openai.autolog()   # trace every LLM call

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The documents
# MAGIC 12 monthly sales reports and 3 company policies, stored as PDF files in the `shared.docs` volume.

# COMMAND ----------

docs = sorted(f.name for f in dbutils.fs.ls(ws.docs_dir) if f.name.endswith(".pdf"))
print(len(docs), "documents:", docs)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Extract the text, page by page
# MAGIC Files in a volume can be read like local files under `/Volumes/...`.

# COMMAND ----------

pages = []
for name in docs:
    reader = PdfReader(f"{ws.docs_dir}/{name}")
    for i, page in enumerate(reader.pages, start=1):
        pages.append({"doc_name": name, "page": i, "text": page.extract_text() or ""})
print(len(pages), "pages")
print(pages[[p["doc_name"] for p in pages].index("sales_report_2025_11.pdf")]["text"][:800])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Split the text into chunks
# MAGIC The model only receives a few passages, so documents are split into overlapping chunks of about 800 characters.
# MAGIC Overlap keeps sentences that cross a boundary in at least one chunk.

# COMMAND ----------

def chunk_text(text, size=800, overlap=150):
    """You write it here to understand it; the same function is in src/workshop/retrieval.py for reuse."""
    # Exercise: Split text into chunks of `size` characters, each starting `size - overlap` characters after the previous one
    text = " ".join(text.split())
    chunks, start = [], 0
    while start < len(text):
        chunks.append(text[start:start + size])
        start += size - overlap
    return chunks

rows = []
for p in pages:
    for j, c in enumerate(chunk_text(p["text"])):
        rows.append({"chunk_id": f"{p['doc_name']}-p{p['page']}-c{j}", "doc_name": p["doc_name"], "page": p["page"], "text": c})
print(len(rows), "chunks")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Store the chunks in a Delta table
# MAGIC AI Search keeps the index in sync with this table. It needs a primary key and **Change Data Feed** enabled.

# COMMAND ----------

spark.createDataFrame(rows).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("doc_chunks")
spark.sql("ALTER TABLE doc_chunks SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
display(spark.table("doc_chunks").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Create the AI Search index
# MAGIC A **Delta Sync index** computes the embeddings with the embedding model endpoint and keeps them up to date when the table changes.
# MAGIC The first sync takes a few minutes. All participants share one endpoint; each has their own index.

# COMMAND ----------

from databricks.vector_search.client import VectorSearchClient

vsc = VectorSearchClient(disable_notice=True)
source_table = f"{ws.catalog}.{ws.schema}.doc_chunks"
existing = [i["name"] for i in vsc.list_indexes(ws.ai_search_endpoint).get("vector_indexes", [])]

if ws.doc_index in existing:
    index = vsc.get_index(ws.ai_search_endpoint, ws.doc_index)
    index.sync()
    print("Index exists: sync started")
else:
    # Exercise: Create a TRIGGERED delta sync index on source_table (primary key chunk_id, embeddings computed from the text column with ws.embedding_model)
    index = vsc.create_delta_sync_index(
        endpoint_name=ws.ai_search_endpoint,
        index_name=ws.doc_index,
        source_table_name=source_table,
        pipeline_type="TRIGGERED",
        primary_key="chunk_id",
        embedding_source_column="text",
        embedding_model_endpoint_name=ws.embedding_model,
    )
    print("Index creation started")

# COMMAND ----------

# Wait until the index is ready (a few minutes the first time)
for _ in range(60):
    status = index.describe().get("status", {})
    if status.get("ready"):
        break
    print(status.get("detailed_state", "starting"), "...")
    time.sleep(20)
print("Ready:", status.get("ready"), "-", status.get("indexed_row_count"), "chunks indexed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Semantic search
# MAGIC The question does not use the same words as the report, but the right passage comes back first: the search works on **meaning**.

# COMMAND ----------

def search_documents(query, k=5):
    res = index.similarity_search(query_text=query, columns=["doc_name", "page", "text"], num_results=k)
    return [{"doc_name": r[0], "page": r[1], "text": r[2], "score": round(r[3], 3)} for r in res["result"]["data_array"]]

for r in search_documents("Why were outdoor products unavailable in November?", k=3):
    print(f"[{r['score']}] {r['doc_name']} p.{r['page']}: {r['text'][:150]}...")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Generate a grounded answer
# MAGIC We give the retrieved passages to a chat model hosted by Databricks (Foundation Model APIs) and ask it to answer **only** from them, with citations.

# COMMAND ----------

from databricks.sdk import WorkspaceClient
llm = WorkspaceClient().serving_endpoints.get_open_ai_client()

from workshop.prompts import load_prompt
from workshop.retrieval import format_passages

SYSTEM = load_prompt("rag")      # stored in src/workshop/prompt_files/rag.md: edit the file to change the prompt
print(SYSTEM)

@mlflow.trace(name="rag_answer")
def rag_answer(question):
    passages = search_documents(question)
    context = format_passages(passages)      # "[doc, page N]" + text for each passage
    # Exercise: Call the chat model (ws.chat_model) with the SYSTEM prompt and a user message containing the context and the question
    resp = llm.chat.completions.create(
        model=ws.chat_model,
        messages=[{"role": "system", "content": SYSTEM},
                  {"role": "user", "content": f"Passages:\n{context}\n\nQuestion: {question}"}],
        max_tokens=600, temperature=0)
    return resp.choices[0].message.content

print(rag_answer("What is the return period for online orders?"))

# COMMAND ----------

print(rag_answer("What happened to Alpine Gear Co. in November 2025?"))

# COMMAND ----------

# The answer is not in the documents: the model should say so instead of guessing
print(rag_answer("What is the CEO's favourite colour?"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7b. AI Functions: call a model directly from SQL
# MAGIC You do not always need Python or an agent. **AI Functions** run a model on every row of a query, on serverless compute or a SQL warehouse:
# MAGIC * task-specific functions such as `ai_summarize`, `ai_classify`, `ai_extract`, `ai_analyze_sentiment`,
# MAGIC * `ai_query` for any prompt and any model endpoint.
# MAGIC
# MAGIC This is how you enrich thousands of rows (support tickets, reviews, reports) in one SQL statement.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Summarize the first chunk of each monthly report in 20 words
# MAGIC SELECT doc_name, ai_summarize(text, 20) AS summary
# MAGIC FROM doc_chunks
# MAGIC WHERE doc_name LIKE 'sales_report%' AND chunk_id LIKE '%-p1-c0'
# MAGIC ORDER BY doc_name

# COMMAND ----------

# Exercise: Use ai_query with ws.chat_model to label each monthly report as 'good', 'normal' or 'bad' (one word), from the first chunk of each report
labels = spark.sql(f"""
    SELECT doc_name,
           ai_query('{ws.chat_model}',
                    CONCAT('Answer with one word only (good, normal or bad): how was this sales month? ', text)) AS assessment
    FROM doc_chunks
    WHERE doc_name LIKE 'sales_report%' AND chunk_id LIKE '%-p1-c0'
    ORDER BY doc_name""")
display(labels)

# COMMAND ----------

# MAGIC %md **Expected:** one short summary per report, and November labelled *bad*. AI Functions are billed like any model call: use them on the rows you need.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check your work
# MAGIC Run the cell below. Every line should start with a green check mark.

# COMMAND ----------

ws.check_lab(7)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Look at the traces
# MAGIC Click **Traces** under the cells above (or open the notebook's MLflow experiment): each answer shows the retrieval step, the passages and the LLM call with its tokens and latency.
# MAGIC
# MAGIC **Done!** Your knowledge agent works. In Lab 8 you combine it with the data analyst agent.