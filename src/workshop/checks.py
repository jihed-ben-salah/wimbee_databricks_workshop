"""'Check your work' tests run at the end of each lab. Each check prints a green tick or a red cross with a hint."""

from __future__ import annotations

from collections.abc import Callable

from workshop import tools
from workshop.settings import Settings


class Checker:
    def __init__(self, spark, dbutils, settings: Settings):
        self.spark, self.dbutils, self.s = spark, dbutils, settings
        self.results: list[bool] = []

    # ------------------------------------------------------------ helpers
    def ok(self, condition: bool, message: str, hint: str = "") -> bool:
        print(("✅ " if condition else "❌ ") + message + ("" if condition else f"\n     -> {hint}"))
        self.results.append(bool(condition))
        return bool(condition)

    def exists(self, table: str) -> bool:
        return self.spark.catalog.tableExists(f"{self.s.cs}.{table}")

    def count(self, table: str) -> int:
        return self.spark.table(f"{self.s.cs}.{table}").count() if self.exists(table) else 0

    def scalar(self, sql: str):
        return self.spark.sql(sql).first()[0]

    def functions(self) -> list[str]:
        return [r[0].split(".")[-1] for r in self.spark.sql(f"SHOW USER FUNCTIONS IN {self.s.cs}").collect()]

    def grants(self, table: str) -> list:
        if not self.exists(table):
            return []
        return self.spark.sql(f"SHOW GRANTS `{self.s.agents_group}` ON TABLE {self.s.cs}.{table}").collect()

    # ------------------------------------------------------------ labs
    def lab1(self, **_):
        folders = [f.name.rstrip("/") for f in self.dbutils.fs.ls(self.s.raw_dir)]
        self.ok(
            all(d in folders for d in ["customers", "products", "orders", "order_items", "late_updates"]),
            "the 5 dataset folders are in the raw volume",
            "ask the facilitator to run 01_generate_data",
        )
        self.ok(
            len(self.dbutils.fs.ls(f"{self.s.raw_dir}/orders")) == 12,
            "the orders folder has 12 monthly files",
            "ask the facilitator to run 01_generate_data",
        )

    def lab2(self, **_):
        self.ok(self.count("sales_events") >= 30_000_000, "sales_events has 30 million rows", "run section 4 again")
        for t in ["customers", "products", "order_items", "late_updates"]:
            self.ok(self.count(f"bronze_{t}") > 0, f"bronze_{t} exists", "complete the TODO in section 5")
        files = (
            self.scalar(f"SELECT COUNT(DISTINCT _source_file) FROM {self.s.cs}.bronze_orders")
            if self.exists("bronze_orders")
            else 0
        )
        self.ok(
            files == 12,
            "Auto Loader loaded the 12 monthly order files into bronze_orders",
            "complete the TODO in section 6 and run both steps",
        )

    def lab3(self, **_):
        dup = (
            self.scalar(f"SELECT COUNT(*) - COUNT(DISTINCT order_id) FROM {self.s.cs}.silver_orders")
            if self.exists("silver_orders")
            else -1
        )
        self.ok(dup == 0, "silver_orders has no duplicate orders", "use dropDuplicates(['order_id'])")
        ops = (
            [r.operation for r in self.spark.sql(f"DESCRIBE HISTORY {self.s.cs}.silver_orders").collect()]
            if self.exists("silver_orders")
            else []
        )
        self.ok("MERGE" in ops, "late updates were merged into silver_orders", "run the MERGE cell")
        self.ok(
            self.count("gold_monthly_revenue") == 12,
            "gold_monthly_revenue has 12 months",
            "check the Silver tables, then rebuild Gold",
        )
        self.ok(
            self.count("gold_product_performance") > 1000,
            "gold_product_performance is filled",
            "complete the TODO for gold_product_performance",
        )
        self.ok(
            self.count("gold_regional_kpis") == 60,
            "gold_regional_kpis has 12 months x 5 regions",
            "complete the TODO for gold_regional_kpis",
        )
        cols = (
            self.spark.sql(f"DESCRIBE DETAIL {self.s.cs}.silver_orders").first().clusteringColumns
            if self.exists("silver_orders")
            else []
        )
        self.ok(
            bool(cols) and "order_date" in cols,
            "silver_orders uses liquid clustering on order_date",
            "complete the TODO in section 7",
        )

    def lab4(self, **_):
        fns = self.functions()
        for f in tools.tool_names():
            self.ok(f in fns, f"function {f} is registered", "run the CREATE FUNCTION cells")
        if "revenue_change" in fns:
            top = self.spark.sql(f"SELECT * FROM {self.s.cs}.revenue_change('2025-10', '2025-11')").first()
            self.ok(
                top is not None and top.category == "Outdoor",
                "revenue_change finds the Outdoor products first",
                "check the ORDER BY of the function",
            )

    def lab5(self, **_):
        for t in ["gold_monthly_revenue", "gold_product_performance", "gold_regional_kpis"]:
            self.ok(
                any(r.ActionType == "SELECT" for r in self.grants(t)),
                f"{self.s.agents_group} can read {t}",
                "complete the GRANT TODO",
            )
        self.ok(
            len(self.grants("silver_customers")) == 0,
            f"{self.s.agents_group} cannot read silver_customers",
            "revoke that grant: the agents must only see Gold",
        )
        fns = self.functions()
        self.ok(
            "mask_customer_name" in fns and "region_filter" in fns,
            "the column mask and row filter functions exist",
            "run section 5",
        )

    def lab6(self, **_):
        from databricks.sdk import WorkspaceClient

        w = WorkspaceClient()
        found = list(w.jobs.list(name=f"workshop_pipeline_{self.s.schema}"))
        self.ok(len(found) == 1, f"job workshop_pipeline_{self.s.schema} exists", "run section 2")
        if found:
            job = w.jobs.get(found[0].job_id)
            self.ok(len(job.settings.tasks) == 5, "the job has 5 tasks", "complete the TODO in section 1")
            runs = list(w.jobs.list_runs(job_id=job.job_id, limit=1))
            self.ok(
                bool(runs) and str(runs[0].state.result_state).endswith("SUCCESS"),
                "the last run succeeded",
                "open the run and look at the failed task",
            )
        pipes = list(w.pipelines.list_pipelines(filter=f"name LIKE 'workshop_declarative_{self.s.schema}'"))
        self.ok(len(pipes) == 1, f"declarative pipeline workshop_declarative_{self.s.schema} exists", "run section 5")
        self.ok(
            self.count("dp_gold_monthly_revenue") == 12,
            "the pipeline produced dp_gold_monthly_revenue (12 months)",
            "start a pipeline update and wait for COMPLETED",
        )

    def lab6b(self, **_):
        from databricks.sdk import WorkspaceClient

        try:
            names = [d.display_name for d in WorkspaceClient().lakeview.list()]
            self.ok(
                any(self.s.schema in (x or "") for x in names),
                f"a dashboard named 'Sales overview - {self.s.schema}' exists",
                "create and name the dashboard (section 3)",
            )
        except Exception as e:  # the dashboards API may not be available everywhere
            print("Dashboard check skipped:", str(e).splitlines()[0][:100])
        print("Genie: check in the UI that your space answers the first three questions of section 4.")

    def lab7(self, **_):
        self.ok(self.count("doc_chunks") > 15, "doc_chunks contains the document chunks", "run sections 2 to 4")
        try:
            from databricks.vector_search.client import VectorSearchClient

            status = (
                VectorSearchClient(disable_notice=True)
                .get_index(self.s.ai_search_endpoint, self.s.doc_index)
                .describe()
                .get("status", {})
            )
            self.ok(
                bool(status.get("ready")), "your AI Search index is ready", "wait a few minutes and run the check again"
            )
        except Exception as e:
            self.ok(False, "your AI Search index exists", "run section 5 (" + str(e).splitlines()[0][:80] + ")")

    def lab8(self, assistant: Callable | None = None, **_):
        fns = self.functions()
        self.ok(
            all(f in fns for f in tools.tool_names()),
            "the 4 tool functions are available",
            "use ws.restore_checkpoint(8)",
        )
        self.ok(callable(assistant), "the supervisor function assistant() is defined", "run section 5")

    def lab9(self, **_):
        import mlflow

        runs = mlflow.search_runs(filter_string="tags.mlflow.runName = 'supervisor_v2'")
        self.ok(len(runs) > 0, "the evaluation of supervisor v2 was logged", "complete the TODO in section 4")

    # ------------------------------------------------------------ entry point
    def run(self, lab: int | str, **kwargs) -> bool:
        self.results.clear()
        print(f"Checking Lab {lab} in {self.s.cs}\n")
        getattr(self, f"lab{lab}")(**kwargs)
        passed = all(self.results)
        print("\nAll checks passed. Well done!" if passed else "\nSome checks failed: follow the hints above.")
        return passed
