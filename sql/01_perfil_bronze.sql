-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 01 · Perfil da Bronze (antes de escrever a Silver)
-- MAGIC
-- MAGIC **Objetivo.** Olhar o dado real para definir o contrato da Silver, a decisão de escopo e as regras
-- MAGIC de qualidade a partir do que existe, e não de palpite.
-- MAGIC
-- MAGIC **Onde executar.** SQL Editor ou como notebook SQL. Só lê; não grava nada.
-- MAGIC
-- MAGIC **Tabela analisada.** `lakehouse_camara.bronze.votacoes_2025`. Para outro ano, troque o número nas consultas.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Tamanho, chave e valores nulos

-- COMMAND ----------

SELECT
  COUNT(*)                                        AS linhas,
  COUNT(DISTINCT id)                              AS ids_distintos,
  COUNT_IF(id IS NULL)                            AS id_nulo,
  COUNT_IF(data IS NULL)                          AS data_nula,
  COUNT_IF(dataHoraRegistro IS NULL)              AS data_hora_registro_nula,
  COUNT_IF(siglaOrgao IS NULL)                    AS sigla_orgao_nula,
  COUNT_IF(descricao IS NULL OR TRIM(descricao) = '') AS descricao_vazia,
  COUNT_IF(aprovacao IS NULL)                     AS aprovacao_nula,
  COUNT_IF(proposicaoObjeto IS NULL)              AS proposicao_objeto_nula,
  COUNT_IF(uriProposicaoObjeto IS NULL)           AS uri_proposicao_objeto_nula
FROM lakehouse_camara.bronze.votacoes_2025;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Valores de `aprovacao` e órgãos

-- COMMAND ----------

SELECT aprovacao, COUNT(*) AS votacoes
FROM lakehouse_camara.bronze.votacoes_2025
GROUP BY aprovacao
ORDER BY votacoes DESC;

-- COMMAND ----------

SELECT siglaOrgao, COUNT(*) AS votacoes
FROM lakehouse_camara.bronze.votacoes_2025
GROUP BY siglaOrgao
ORDER BY votacoes DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Formato e intervalo das datas

-- COMMAND ----------

SELECT
  MIN(LENGTH(data))                 AS data_tam_min,
  MAX(LENGTH(data))                 AS data_tam_max,
  MIN(data)                         AS data_min,
  MAX(data)                         AS data_max,
  MIN(LENGTH(dataHoraRegistro))     AS registro_tam_min,
  MAX(LENGTH(dataHoraRegistro))     AS registro_tam_max,
  MIN(dataHoraRegistro)             AS registro_min,
  MAX(dataHoraRegistro)             AS registro_max,
  ANY_VALUE(data)                   AS exemplo_data,
  ANY_VALUE(dataHoraRegistro)       AS exemplo_registro
FROM lakehouse_camara.bronze.votacoes_2025;

-- COMMAND ----------

-- Datas que não convertem (o resultado esperado é 0 nas duas colunas)
SELECT
  COUNT_IF(data IS NOT NULL AND TRY_CAST(data AS DATE) IS NULL)                         AS data_invalida,
  COUNT_IF(dataHoraRegistro IS NOT NULL AND TRY_CAST(dataHoraRegistro AS TIMESTAMP) IS NULL) AS registro_invalido
FROM lakehouse_camara.bronze.votacoes_2025;

-- COMMAND ----------

-- A data da votação coincide com o dia do registro? E há data no futuro ou fora de 2025?
SELECT
  COUNT_IF(TRY_CAST(data AS DATE) <> DATE(TRY_CAST(dataHoraRegistro AS TIMESTAMP))) AS data_diferente_do_registro,
  COUNT_IF(TRY_CAST(dataHoraRegistro AS TIMESTAMP) > current_timestamp())            AS registro_no_futuro,
  COUNT_IF(YEAR(TRY_CAST(data AS DATE)) <> 2025)                                     AS fora_de_2025
FROM lakehouse_camara.bronze.votacoes_2025;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Descrição e placar

-- COMMAND ----------

SELECT
  COUNT(*)                                                         AS linhas,
  COUNT_IF(descricao RLIKE 'Sim:\\s*[0-9]+;\\s*Não:\\s*[0-9]+')     AS com_placar,
  MIN(LENGTH(descricao))                                           AS descricao_tam_min,
  MAX(LENGTH(descricao))                                           AS descricao_tam_max
FROM lakehouse_camara.bronze.votacoes_2025;

-- COMMAND ----------

SELECT id, siglaOrgao, aprovacao, descricao
FROM lakehouse_camara.bronze.votacoes_2025
WHERE descricao RLIKE 'Sim:\\s*[0-9]+;\\s*Não:\\s*[0-9]+'
LIMIT 5;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Votações por mês (para conferir a distribuição que a Gold vai mostrar)

-- COMMAND ----------

SELECT DATE_TRUNC('MONTH', TRY_CAST(data AS DATE)) AS mes, COUNT(*) AS votacoes
FROM lakehouse_camara.bronze.votacoes_2025
GROUP BY 1
ORDER BY 1;