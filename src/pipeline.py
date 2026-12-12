"""Orquestrador genérico: uma implementação para todas as coleções."""
import json
from uuid import uuid4
from pymongo import MongoClient
from pyspark.sql import functions as F
from .core import utc_now, validate_config
from . import extract, load, control


class QualityError(Exception):
    """Mensagem controlada, sem dados ou credenciais."""


def run_collection(spark, client, cfg, spec, run_id):
    target, name = spec["destino"], spec["collection"]
    start = utc_now()
    row = dict(_ingestion_id=run_id, database=cfg["database"], collection=name,
               destino=target, load_type=spec["modo_carga"], start_time=start,
               status="FAILED", qtd_gravada_destino=0)
    result = None
    attempted_merge = False
    try:
        if name not in client[cfg["database"]].list_collection_names():
            raise QualityError("Coleção inexistente ou inacessível")
        load.create_target(spark, target)
        initial = (control.last_watermark(spark, cfg["control_table"], cfg["database"], name, target)
                   if spec["modo_carga"] == "incremental" else None)
        row["watermark_inicial"] = initial
        row["watermark_final"] = initial
        result = extract.extract(client[cfg["database"]][name], spec, cfg, run_id, initial)
        row.update(qtd_lida_origem=result["read"], qtd_esperada_origem=result["expected"],
                   qtd_origem_acumulada=result["source_total"])
        df = load.read_stage(spark, result, spec, cfg, run_id)
        quality = load.quality(df)
        row.update(quality)
        if (quality["stage_count"] != result["read"] or result["read"] != result["expected"] or
                quality["pct_nulos_source_id"] != 0 or quality["qtd_ids_duplicados_lote"] != 0 or
                quality["bad_payload"] != 0):
            raise QualityError("Divergência de contagem, chave nula ou duplicada no lote")
        if result["read"]:
            attempted_merge = True
            load.load(spark, df, target, spec["partitions"], run_id)
        row.update(load.reconcile(spark, df, target, run_id))
        if (row["qtd_reconciliada"] != result["read"] or row["qtd_ja_existente"] < 0 or
                row["qtd_ids_destino"] < result["source_total"]):
            raise QualityError("Reconciliação divergente: cobertura do lote ou IDs acumulados")
        row.update(status="SUCCESS", watermark_final=result["watermark"])
    except Exception as exc:
        # Pode ter ocorrido commit mesmo se o cliente perdeu a resposta. Verificar o run_id.
        if attempted_merge:
            try:
                row["qtd_gravada_destino"] = spark.table(target).filter(F.col("_ingestion_id") == run_id).count()
                row["status"] = "PARTIAL" if row["qtd_gravada_destino"] else "FAILED"
            except Exception:
                row["qtd_gravada_destino"] = None
                row["status"] = "PARTIAL"  # commit incerto; watermark não avança
        row["mensagem_erro"] = str(exc) if isinstance(exc, QualityError) else type(exc).__name__
        row["watermark_final"] = row.get("watermark_inicial")
    finally:
        end = utc_now()
        row.update(end_time=end, duracao_seg=(end-start).total_seconds())
        control.log_result(spark, cfg["control_table"], row)
    print(f'{name}: {row["status"]} | lidos={row.get("qtd_lida_origem")} | novos={row.get("qtd_gravada_destino")} | erro={row.get("mensagem_erro")}')
    return row["status"]


def run_pipeline(spark, dbutils, cfg):
    validate_config(cfg)
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    control.create_log(spark, cfg["control_table"])
    run_id = str(uuid4())
    print(f"ingestion_id: {run_id}")
    uri = dbutils.secrets.get(scope=cfg["secret_scope"], key=cfg["secret_key"])
    statuses = []
    with MongoClient(uri, tz_aware=True, serverSelectionTimeoutMS=15000,
                     socketTimeoutMS=120000, maxPoolSize=4, retryReads=True,
                     appname="databricks-mflix-ingestion") as client:
        for spec in cfg["collections"]:
            statuses.append(run_collection(spark, client, cfg, spec, run_id))
    if any(s != "SUCCESS" for s in statuses):
        raise RuntimeError(f"Execução {run_id} contém falhas; consulte control_ingestion_log")
    return run_id
