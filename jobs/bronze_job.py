# Databricks notebook source
# MAGIC %md
# MAGIC # Validação Bronze dependente da ingestão
# COMMAND ----------
import sys
from pyspark.sql import functions as F

dbutils.widgets.text("project_root", "")
dbutils.widgets.text("config_file", "collections.json")
dbutils.widgets.text("collection", "all")
dbutils.widgets.text("ingestion_id", "")
root = dbutils.widgets.get("project_root").strip()
assert root.startswith("/Workspace/")
sys.path.insert(0, root)
from src.configuration import read_config
cfg = read_config(root, dbutils.widgets.get("config_file"), dbutils.widgets.get("collection"))
run_id = dbutils.widgets.get("ingestion_id").strip()
assert run_id, "Informe ingestion_id da execução a validar"
logs = spark.table(cfg["control_table"]).filter(F.col("_ingestion_id") == run_id)
display(logs)
assert logs.count() == len(cfg["collections"]), "Quantidade de logs divergente"
assert logs.select("collection").distinct().count() == len(cfg["collections"])
assert logs.filter(F.col("status") != "SUCCESS").count() == 0
# COMMAND ----------
for spec in cfg["collections"]:
    df = spark.table(spec["destino"])
    required = {"_source_id", "_record_hash", "body", "_ingestion_id", "_ingestion_timestamp",
                "_source_path", "_load_type", "_ingestion_date", "_rescue_bson_base64"}
    assert required <= set(df.columns), "Colunas de controle ausentes"
    assert df.filter(F.col("_source_id").isNull()).count() == 0
    assert df.groupBy("_source_id", "_record_hash").count().filter("count > 1").count() == 0
    assert df.filter(F.col("body").isNull() & F.col("_rescue_bson_base64").isNull()).count() == 0
    detail = spark.sql(f'DESCRIBE DETAIL {spec["destino"]}').first()
    assert detail["format"] == "delta" and detail["partitionColumns"] == ["_ingestion_date"]
    print(spec["collection"], "OK")
