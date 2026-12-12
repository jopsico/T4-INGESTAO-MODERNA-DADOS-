# Databricks notebook source
# MAGIC %pip install pymongo pyyaml
# COMMAND ----------
dbutils.library.restartPython()
# COMMAND ----------
# MAGIC %md
# MAGIC # 02 — Ingestão genérica
# MAGIC Informe o caminho absoluto da raiz do projeto no Workspace (Git folder). Não é o caminho do volume.
# COMMAND ----------
import sys

dbutils.widgets.text("project_root", "")
dbutils.widgets.text("config_file", "collections.json")
dbutils.widgets.text("collection", "all")
root = dbutils.widgets.get("project_root").strip()
assert root.startswith("/Workspace/"), "Informe project_root absoluto /Workspace/..."
sys.path.insert(0, root)
from src.pipeline import run_pipeline

from src.configuration import read_config
cfg = read_config(root, dbutils.widgets.get("config_file"), dbutils.widgets.get("collection"))
# COMMAND ----------
run_id = run_pipeline(spark, dbutils, cfg)
dbutils.jobs.taskValues.set(key="ingestion_id", value=run_id)
# COMMAND ----------
from pyspark.sql import functions as F
display(spark.table(cfg["control_table"]).filter(F.col("_ingestion_id") == run_id))
