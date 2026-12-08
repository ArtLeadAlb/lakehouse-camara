-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 00 · Setup do Unity Catalog
-- MAGIC
-- MAGIC **Objetivo.** Criar o catálogo próprio do projeto, os schemas `bronze`, `silver` e `gold`
-- MAGIC e o volume `landing`.
-- MAGIC
-- MAGIC **Onde executar.** SQL Editor do Databricks (ou este arquivo importado como notebook SQL).
-- MAGIC
-- MAGIC **Decisão.** O volume `landing` fica dentro do schema `bronze`, para manter os três schemas
-- MAGIC pedidos no requisito 1. O caminho dos arquivos é `/Volumes/lakehouse_camara/bronze/landing/`.
-- MAGIC
-- MAGIC **Idempotente.** Pode ser executado mais de uma vez (`IF NOT EXISTS`).

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS lakehouse_camara
COMMENT 'Projeto final: Lakehouse com as votações da Câmara dos Deputados (API Dados Abertos)';

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS lakehouse_camara.bronze
COMMENT 'Dado bruto da API em Delta, uma tabela por ano, sem transformação';

CREATE SCHEMA IF NOT EXISTS lakehouse_camara.silver
COMMENT 'Dado tipado, validado e deduplicado, com MERGE idempotente';

CREATE SCHEMA IF NOT EXISTS lakehouse_camara.gold
COMMENT 'Tabelas analíticas que respondem às perguntas de negócio';

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS lakehouse_camara.bronze.landing
COMMENT 'Landing: JSON originais da API, organizados por ano e trimestre';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Validação (conferir a saída de cada comando)

-- COMMAND ----------

SHOW SCHEMAS IN lakehouse_camara;

-- COMMAND ----------

SHOW VOLUMES IN lakehouse_camara.bronze;