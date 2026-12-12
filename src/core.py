"""Helpers independentes de Spark e de credenciais."""
import hashlib
import json
import re
from datetime import datetime, timezone


def utc_now():
    return datetime.now(timezone.utc)


def watermark_iso(value):
    if not isinstance(value, datetime):
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds")


def query_for(mode, field, initial):
    if mode == "full":
        return {}
    if mode != "incremental" or not field:
        raise ValueError("Modo ou campo de watermark inválido")
    if initial is None:
        return {}
    return {field: {"$gt": datetime.fromisoformat(initial)}}


def content_hash(body):
    # Normaliza ordem de chaves, mas mantém ordem de arrays e tipos Extended JSON.
    normalized = json.dumps(json.loads(body), sort_keys=True, ensure_ascii=True,
                            separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def table_name(value):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){2}", value):
        raise ValueError("Nome deve ser catalog.schema.table")
    return value


def validate_config(cfg):
    table_name(cfg["control_table"])
    if not re.fullmatch(r"/Volumes/[A-Za-z_][A-Za-z0-9_]*/[A-Za-z_][A-Za-z0-9_]*/[A-Za-z_][A-Za-z0-9_]*", cfg["staging_volume"]):
        raise ValueError("staging_volume inválido")
    if not 1 <= cfg["batch_size"] <= 10000 or not 1 <= cfg["max_attempts"] <= 5:
        raise ValueError("Limites de extração inválidos")
    if cfg["max_divergence"] != 0:
        raise ValueError("Este projeto adota limiar zero")
    seen, targets = set(), set()
    for c in cfg["collections"]:
        name = c["collection"]
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) or name in seen:
            raise ValueError("Coleção inválida ou repetida")
        seen.add(name)
        target = table_name(c["destino"])
        if target in targets or target == cfg["control_table"]:
            raise ValueError("Destino repetido")
        targets.add(target)
        if c["modo_carga"] not in {"full", "incremental"}:
            raise ValueError("Modo inválido")
        if c["modo_carga"] == "incremental" and not c["campo_watermark"]:
            raise ValueError("Watermark obrigatória")
        if not 1 <= c["partitions"] <= 8:
            raise ValueError("Partições inválidas")
        projection = c.get("projection", {})
        if projection.get("_id") == 0 or (c["campo_watermark"] and projection.get(c["campo_watermark"]) == 0):
            raise ValueError("Projection não pode excluir chaves de controle")
        if any(v != 0 for v in projection.values()):
            raise ValueError("Este projeto utiliza somente projection de exclusão")
    if not seen:
        raise ValueError("Configuração sem coleções")
    return cfg
