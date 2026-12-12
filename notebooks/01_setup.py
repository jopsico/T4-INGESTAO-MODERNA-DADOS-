# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Preparação (uma vez)
# MAGIC Se não tiver CREATE CATALOG, use um catálogo autorizado e ajuste todos os destinos e volume no JSON.
# COMMAND ----------
spark.sql("CREATE CATALOG IF NOT EXISTS bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS bronze.sample_mflix")
spark.sql("CREATE VOLUME IF NOT EXISTS bronze.sample_mflix.staging")
# COMMAND ----------
display(spark.sql("SHOW VOLUMES IN bronze.sample_mflix"))
