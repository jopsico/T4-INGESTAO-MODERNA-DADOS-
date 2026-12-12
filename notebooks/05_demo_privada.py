# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — Evidência controlada (somente cluster privado/autorizado)
# MAGIC NÃO utilizar no cluster compartilhado do professor. A chave separada deve apontar ao seu MongoDB privado. O banco e as tabelas são isolados. Antes de executar, confira que o banco de demo está vazio/não utilizado. Não há exclusão automática de dados.
# COMMAND ----------
# MAGIC %pip install pymongo
# COMMAND ----------
dbutils.library.restartPython()
# COMMAND ----------
from pymongo import MongoClient
from datetime import datetime, timezone

dbutils.widgets.text("fase", "inicial")
dbutils.widgets.text("confirmacao", "")
assert dbutils.widgets.get("confirmacao") == "CLUSTER_PRIVADO_AUTORIZADO", "Confirme que o cluster é próprio/autorizado"
fase = dbutils.widgets.get("fase")
assert fase in {"inicial", "novo"}
# COMMAND ----------
spark.sql("CREATE SCHEMA IF NOT EXISTS bronze.sample_mflix_demo")
spark.sql("CREATE VOLUME IF NOT EXISTS bronze.sample_mflix_demo.staging")
# COMMAND ----------
uri = dbutils.secrets.get(scope="conn-db", key="cnn-mongodb-demo-private")
with MongoClient(uri, serverSelectionTimeoutMS=15000, tz_aware=True) as client:
    coll = client["mflix_ingestion_demo"]["comments"]
    if fase == "inicial":
        assert coll.count_documents({}) == 0, "Demo já contém dados; não reiniciar automaticamente"
        coll.insert_many([
            {"_id": "demo-001", "text": "Comentário sintético A", "date": datetime(2026,1,1,tzinfo=timezone.utc)},
            {"_id": "demo-002", "text": "Comentário sintético B", "date": datetime(2026,1,2,tzinfo=timezone.utc)}
        ])
    else:
        assert coll.count_documents({"_id": "demo-001"}) == 1, "Execute a fase inicial primeiro"
        coll.update_one({"_id": "demo-003"}, {"$setOnInsert": {"text": "Novo comentário sintético", "date": datetime.now(timezone.utc)}}, upsert=True)
    print("Documentos de demo:", coll.count_documents({}))
del uri
# COMMAND ----------
# MAGIC %md
# MAGIC Execute `jobs/ingestion_job` com `config_file=demo.json` depois da fase inicial. Execute novamente sem modificar a origem. Depois execute a fase `novo` acima e rode `jobs/ingestion_job` pela terceira vez. Use `jobs/bronze_job` com a mesma config e os IDs de run. Consulte `bronze.sample_mflix_demo.control_ingestion_log` para registrar 2, 0 e 1 leituras e inserções esperadas (apenas no cenário isolado recém-criado).
