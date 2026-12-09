-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04a · Gold: votações por órgão e mês
-- MAGIC
-- MAGIC **Pergunta de negócio.** Em quais órgãos da Câmara as votações acontecem, com que volume mês a mês
-- MAGIC e qual a taxa de aprovação de cada órgão?
-- MAGIC
-- MAGIC **Tabela.** `lakehouse_camara.gold.votacoes_orgao_mes`
-- MAGIC
-- MAGIC **Grão.** Uma linha por **órgão** (`sigla_orgao`) e **mês** (`ano`, `mes`).
-- MAGIC
-- MAGIC **Transformações.**
-- MAGIC - Agrupa `silver.votacoes` por órgão e mês da `data_votacao`.
-- MAGIC - Conta votações por resultado: aprovadas (`aprovacao = 1`), rejeitadas (`aprovacao = 0`) e sem resultado (`aprovacao` nula).
-- MAGIC - `taxa_aprovacao_pct` = aprovadas / (aprovadas + rejeitadas) x 100. **Votações sem resultado ficam fora do
-- MAGIC   denominador**, porque a API não informa o desfecho delas. Se o órgão não teve nenhuma votação com resultado
-- MAGIC   no mês, a taxa fica nula (não zero).
-- MAGIC
-- MAGIC **Dependência.** `03_silver.sql` executado. Não tem parâmetro: recalcula tudo a partir da Silver inteira
-- MAGIC (`CREATE OR REPLACE`), então rodar de novo dá o mesmo resultado.
-- MAGIC
-- MAGIC **Reconciliação.** No fim, cada soma da Gold é comparada com a Silver calculada de forma independente
-- MAGIC (a partir de `aprovacao`, não de `resultado`). Divergência faz o notebook falhar.

-- COMMAND ----------

CREATE OR REPLACE TABLE lakehouse_camara.gold.votacoes_orgao_mes (
  sigla_orgao         STRING COMMENT 'Sigla do órgão onde ocorreram as votações (PLEN, CCJC etc.)',
  ano                 INT    COMMENT 'Ano da votação',
  mes                 INT    COMMENT 'Mês da votação (1 a 12)',
  mes_referencia      DATE   COMMENT 'Primeiro dia do mês, para ordenar e plotar séries temporais',
  votacoes            BIGINT COMMENT 'Total de votações do órgão no mês',
  aprovadas           BIGINT COMMENT 'Votações com resultado aprovado (aprovacao = 1)',
  rejeitadas          BIGINT COMMENT 'Votações com resultado rejeitado (aprovacao = 0)',
  sem_resultado       BIGINT COMMENT 'Votações em que a API não informa o resultado (aprovacao nula)',
  taxa_aprovacao_pct  DOUBLE COMMENT 'Aprovadas / (aprovadas + rejeitadas) x 100, com 2 casas. Ignora sem_resultado. Nula se não houve votação com resultado'
)
USING DELTA
COMMENT 'Gold: votações da Câmara por órgão e mês, com contagem por resultado e taxa de aprovação. Grão: um órgão em um mês. Fonte: lakehouse_camara.silver.votacoes.';

-- COMMAND ----------

INSERT INTO lakehouse_camara.gold.votacoes_orgao_mes
SELECT
  sigla_orgao,
  YEAR(data_votacao)                                                   AS ano,
  MONTH(data_votacao)                                                  AS mes,
  trunc(data_votacao, 'MM')                                            AS mes_referencia,
  COUNT(*)                                                             AS votacoes,
  COUNT_IF(aprovacao = 1)                                              AS aprovadas,
  COUNT_IF(aprovacao = 0)                                              AS rejeitadas,
  COUNT_IF(aprovacao IS NULL)                                          AS sem_resultado,
  CAST(ROUND(100.0 * COUNT_IF(aprovacao = 1)
             / NULLIF(COUNT_IF(aprovacao IN (0, 1)), 0), 2) AS DOUBLE) AS taxa_aprovacao_pct
FROM lakehouse_camara.silver.votacoes
GROUP BY sigla_orgao, YEAR(data_votacao), MONTH(data_votacao), trunc(data_votacao, 'MM');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Reconciliação contra a Silver (soma dos valores, não só contagem de linhas)

-- COMMAND ----------

WITH gold AS (
  SELECT SUM(votacoes) AS votacoes, SUM(aprovadas) AS aprovadas,
         SUM(rejeitadas) AS rejeitadas, SUM(sem_resultado) AS sem_resultado
  FROM lakehouse_camara.gold.votacoes_orgao_mes
),
silver AS (
  SELECT COUNT(*)                     AS votacoes,
         COUNT_IF(aprovacao = 1)      AS aprovadas,
         COUNT_IF(aprovacao = 0)      AS rejeitadas,
         COUNT_IF(aprovacao IS NULL)  AS sem_resultado
  FROM lakehouse_camara.silver.votacoes
)
SELECT 'votações' AS metrica, g.votacoes AS gold, s.votacoes AS silver,
       CASE WHEN g.votacoes = s.votacoes THEN 'OK'
            ELSE raise_error('Reconciliação falhou: votações') END AS conferencia
FROM gold g CROSS JOIN silver s
UNION ALL
SELECT 'aprovadas', g.aprovadas, s.aprovadas,
       CASE WHEN g.aprovadas = s.aprovadas THEN 'OK' ELSE raise_error('Reconciliação falhou: aprovadas') END
FROM gold g CROSS JOIN silver s
UNION ALL
SELECT 'rejeitadas', g.rejeitadas, s.rejeitadas,
       CASE WHEN g.rejeitadas = s.rejeitadas THEN 'OK' ELSE raise_error('Reconciliação falhou: rejeitadas') END
FROM gold g CROSS JOIN silver s
UNION ALL
SELECT 'sem resultado', g.sem_resultado, s.sem_resultado,
       CASE WHEN g.sem_resultado = s.sem_resultado THEN 'OK' ELSE raise_error('Reconciliação falhou: sem resultado') END
FROM gold g CROSS JOIN silver s;

-- COMMAND ----------

-- Coerência interna: aprovadas + rejeitadas + sem resultado = votações, em toda linha da Gold (esperado: 0 linhas ruins)
SELECT COUNT_IF(aprovadas + rejeitadas + sem_resultado <> votacoes) AS linhas_incoerentes,
       CASE WHEN COUNT_IF(aprovadas + rejeitadas + sem_resultado <> votacoes) = 0 THEN 'OK'
            ELSE raise_error('Gold com linhas incoerentes') END AS conferencia
FROM lakehouse_camara.gold.votacoes_orgao_mes;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Amostra: órgãos com mais votações no ano

-- COMMAND ----------

SELECT sigla_orgao,
       SUM(votacoes)       AS votacoes,
       SUM(aprovadas)      AS aprovadas,
       SUM(rejeitadas)     AS rejeitadas,
       SUM(sem_resultado)  AS sem_resultado,
       CAST(ROUND(100.0 * SUM(aprovadas) / NULLIF(SUM(aprovadas) + SUM(rejeitadas), 0), 2) AS DOUBLE) AS taxa_aprovacao_pct
FROM lakehouse_camara.gold.votacoes_orgao_mes
GROUP BY sigla_orgao
ORDER BY votacoes DESC
LIMIT 10;