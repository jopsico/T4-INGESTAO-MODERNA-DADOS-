# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
import sys
from pathlib import Path
from pyspark.sql import functions as F

dbutils.widgets.text("project_root", "")
dbutils.widgets.text("config_file", "collections.json")
dbutils.widgets.text("collection", "comments")
dbutils.widgets.text("ingestion_id", "")

root = dbutils.widgets.get("project_root").strip()
config_file = dbutils.widgets.get("config_file")
collection = dbutils.widgets.get("collection")
run_id = dbutils.widgets.get("ingestion_id").strip()

assert root.startswith("/Workspace/"), "Caminho inválido."
assert Path(root).exists(), "Pasta não encontrada."
assert run_id, "Informe ingestion_id da execução a validar."

if root not in sys.path:
    sys.path.insert(0, root)

from src.configuration import read_config

cfg = read_config(root, config_file, collection)

logs = (
    spark.table(cfg["control_table"])
    .filter(F.col("_ingestion_id") == run_id)
)

display(logs)

assert logs.count() == len(cfg["collections"]), \
    "Quantidade de logs divergente."

assert logs.select("collection").distinct().count() == len(cfg["collections"]), \
    "Quantidade de coleções divergente."

assert logs.filter(
    ~F.col("status").eqNullSafe("SUCCESS")
).count() == 0, "Existem coleções com falha."

print("Configurações carregadas com sucesso!")
print("Ingestion ID:", run_id)
print("Coleção selecionada:", collection)
print("Coleções configuradas:", len(cfg["collections"]))
print("Tabela de controle validada com sucesso!")

# COMMAND ----------

required = {
    "_source_id",
    "_record_hash",
    "body",
    "_ingestion_id",
    "_ingestion_timestamp",
    "_source_path",
    "_load_type",
    "_ingestion_date",
    "_rescue_bson_base64"
}

for spec in cfg["collections"]:

    destino = spec["destino"]
    df = spark.table(destino)

    assert required <= set(df.columns), \
        f"{destino}: colunas de controle ausentes."

    assert df.filter(
        F.col("_source_id").isNull()
    ).count() == 0, f"{destino}: IDs nulos."

    assert df.groupBy(
        "_source_id",
        "_record_hash"
    ).count().filter("count > 1").count() == 0, \
        f"{destino}: registros duplicados."

    assert df.filter(
        F.col("body").isNull() &
        F.col("_rescue_bson_base64").isNull()
    ).count() == 0, f"{destino}: documentos não preservados."

    detail = spark.sql(
        f"DESCRIBE DETAIL {destino}"
    ).first()

    assert detail["format"] == "delta", \
        f"{destino}: formato inválido."

    assert detail["partitionColumns"] == ["_ingestion_date"], \
        f"{destino}: particionamento inválido."

    print(spec["collection"], "OK")

print("\nTodas as validações foram aprovadas!")