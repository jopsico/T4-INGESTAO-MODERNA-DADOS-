-- Databricks notebook source
SELECT collection, status, COUNT(*) AS execucoes,
       SUM(qtd_lida_origem) AS lidos, SUM(qtd_gravada_destino) AS novos,
       AVG(duracao_seg) AS media_segundos
FROM bronze.sample_mflix.control_ingestion_log
GROUP BY collection, status;
-- COMMAND ----------
SELECT DATE(start_time) AS dia_utc, SUM(qtd_gravada_destino) AS novos,
       SUM(CASE WHEN status <> 'SUCCESS' THEN 1 ELSE 0 END) / COUNT(*) AS taxa_falha,
       AVG(duracao_seg) AS media_segundos
FROM bronze.sample_mflix.control_ingestion_log
GROUP BY DATE(start_time) ORDER BY dia_utc;
-- COMMAND ----------
SELECT _ingestion_id, collection, load_type, watermark_inicial, watermark_final,
       qtd_lida_origem, qtd_gravada_destino, qtd_ja_existente, status, start_time
FROM bronze.sample_mflix.control_ingestion_log ORDER BY start_time DESC;
