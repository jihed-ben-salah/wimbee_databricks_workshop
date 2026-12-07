# Wimbee Databricks Workshop - Lab package

Hands-on labs for the workshop *Learning Databricks by building a multi-agent analytics system*.
All data is fictional (company: Northwind Outfitters).

## Structure

```
wimbee_databricks_workshop/
├── workshop.toml          Settings: catalog, schemas, groups, model endpoints, AI Search endpoint (the only file to edit)
├── requirements.txt       Pinned library versions for the AI labs
├── pyproject.toml         Linting (ruff) and test (pytest) configuration
├── src/workshop/          Python package used by every notebook
│   ├── settings.py        Reads workshop.toml, works out each participant's schema
│   ├── prompts/           One Markdown file per prompt (analyst, knowledge, rag, supervisor_v1, supervisor_v2, genie)
│   ├── sql/               One file per Unity Catalog tool function
│   ├── transforms.py      Bronze/Silver/Gold logic (Job, declarative pipeline, tests)
│   ├── tools.py           Tool descriptions for the model, argument validation, safe execution
│   ├── retrieval.py       Chunking and AI Search access
│   ├── agents.py          Agent loop, analyst agent, knowledge agent, supervisor
│   ├── evaluation.py      Evaluation set and custom scorer
│   ├── checkpoints.py     restore_checkpoint: catch up from the reference results
│   └── checks.py          "Check your work" tests at the end of each lab
├── 00_setup/              Facilitator notebooks: environment, data generator, reference solution build
├── labs/                  Participant notebooks (Labs 1-9 and 6b) with # TODO cells
├── solutions/             Complete notebooks, same cells as labs/
├── pipeline/              Notebooks of the Lab 6 Job and the declarative pipeline definition
├── agents/                Agent Bricks deployment guide
├── evaluation/            eval_set.json: 14 questions with expected facts
├── tests/                 pytest suite (runs locally, without Databricks)
├── data/docs/             15 PDF documents
└── guides/                Facilitator guide and participant handout
```

## Conventions

* **Settings** live only in `workshop.toml`. No notebook contains a catalog, volume path or model name.
* **Prompts** live only in `src/workshop/prompt_files/`. Labs load and print them; edit a file to change an agent's behaviour.
* **Reusable code** lives in `src/workshop/`. Lab notebooks keep inline only the code participants are meant to write.
* Every notebook starts with the same setup cell:
  ```python
  import sys
  ROOT = "/Workspace" + dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get().rsplit("/", 2)[0]
  sys.path.insert(0, f"{ROOT}/src")
  from workshop.core import setup
  ws = setup(spark, dbutils)        # ws.catalog, ws.schema, ws.raw_dir, ws.chat_model, ws.check_lab(n), ...
  ```
  After editing a file in `src/workshop/`, restart Python (notebook menu *Run > Restart Python*) to reload it.

## Facilitator: before the workshop

1. Create the groups `workshop_participants` (all attendees) and `workshop_agents` (empty).
2. Check the model names in `workshop.toml` against the Serving page.
3. Run `00_setup/00_setup_environment` with the list of participant emails.
4. Run `00_setup/01_generate_data`.
5. Run `00_setup/02_build_solution` (30-40 minutes): builds the checkpoints **and** tests the package end to end.

## Participants

Clone the whole package folder into your user folder (*Workspace > Shared > right-click > Clone*), then open `labs/`,
attach each notebook to **Serverless** compute and follow Labs 1 to 9 in order.
If a lab did not finish, uncomment `ws.restore_checkpoint(n)` at the top of the next lab.

## Development

```bash
pip install pyspark==3.5.* mlflow databricks-sdk pytest ruff
ruff check . && ruff format --check src tests
pytest            # 110 tests: settings, prompts, tools and their SQL, transforms, agent loop, notebooks
```

## After the workshop

Delete the AI Search endpoint `workshop_ai_search` (billed per hour), the participants' Jobs and declarative pipelines
(`workshop_pipeline_*`, `workshop_declarative_*`), or the whole catalog.
