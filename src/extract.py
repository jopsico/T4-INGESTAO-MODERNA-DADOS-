"""Extração paginada com PyMongo: staging incremental em arquivo JSONL."""
import base64
import hashlib
import json
import os
import time
from bson import BSON, json_util
from bson.objectid import ObjectId
from pymongo.errors import AutoReconnect, ConnectionFailure, CursorNotFound
from .core import content_hash, query_for, watermark_iso


def encode_document(doc, field=None):
    oid = doc.get("_id")
    source_id = (str(oid) if isinstance(oid, ObjectId) else
                 json_util.dumps(oid, json_options=json_util.CANONICAL_JSON_OPTIONS,
                                 sort_keys=True) if oid is not None else None)
    wm = watermark_iso(doc.get(field)) if field else None
    reason = "watermark ausente ou inválida" if field and wm is None else None
    rescue = None
    try:
        body = json_util.dumps(doc, json_options=json_util.CANONICAL_JSON_OPTIONS,
                               ensure_ascii=True, separators=(",", ":"))
        digest = content_hash(body)
    except (TypeError, ValueError, OverflowError):
        # Se nem BSON for serializável, falhar explicitamente; jamais ignorar.
        raw = BSON.encode(doc)
        rescue = base64.b64encode(raw).decode("ascii")
        digest = hashlib.sha256(raw).hexdigest()
        body = None
        reason = "falha na serialização Extended JSON"
    return {"_source_id": source_id, "body": body, "_record_hash": digest,
            "_source_watermark": wm, "_rescue_bson_base64": rescue,
            "_quarantine_reason": reason}


def extract(collection, spec, cfg, run_id, initial):
    field = spec["campo_watermark"] if spec["modo_carga"] == "incremental" else None
    query = query_for(spec["modo_carga"], field, initial)
    projection = spec.get("projection") or None
    folder = f'{cfg["staging_volume"]}/{run_id}/{spec["collection"]}'
    os.makedirs(folder, exist_ok=True)
    for attempt in range(1, cfg["max_attempts"] + 1):
        path = f"{folder}/attempt_{attempt}.jsonl"
        n, max_wm = 0, initial
        try:
            expected = collection.count_documents(query)
            source_total = collection.count_documents({})
            with open(path, "w", encoding="utf-8") as out:
                with collection.find(query, projection=projection,
                                     batch_size=cfg["batch_size"]) as cursor:
                    for doc in cursor:
                        row = encode_document(doc, field)
                        out.write(json.dumps(row, ensure_ascii=True) + "\n")
                        n += 1
                        wm = row["_source_watermark"]
                        if wm is not None and (max_wm is None or wm > max_wm):
                            max_wm = wm
            return {"path": path, "read": n, "expected": expected,
                    "source_total": source_total, "watermark": max_wm, "attempts": attempt}
        except (AutoReconnect, ConnectionFailure, CursorNotFound):
            # Reinicia toda a extração antes de qualquer MERGE. Arquivo incompleto não é usado.
            if attempt == cfg["max_attempts"]:
                raise
            time.sleep(min(2 ** (attempt - 1), 10))
    raise RuntimeError("Extração não concluída")
