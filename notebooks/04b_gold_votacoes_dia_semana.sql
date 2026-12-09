-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04b · Gold: votações por dia da semana e grupo de órgão
-- MAGIC
-- MAGIC **Pergunta de negócio.** Em que dias da semana a Câmara vota, e isso muda entre o Plenário e os demais
-- MAGIC órgãos (comissões e outros)? A taxa de aprovação também muda?
-- MAGIC
-- MAGIC **Tabela.** `lakehouse_camara.gold.votacoes_dia_semana`
-- MAGIC
-- MAGIC **Grão.** Uma linha por **dia da semana** e **grupo de órgão** (`Plenário` ou `Demais órgãos`).
-- MAGIC No máximo 14 linhas.
-- MAGIC
-- MAGIC **Transformações.**
-- MAGIC - `grupo_orgao` = `Plenário` quando `sigla_orgao = 'PLEN'`; qualquer outro órgão é `Demais órgãos`.
-- MAGIC - O dia da semana vem de `data_votacao`, que é completa e válida. **A hora não é usada:** no perfil, em 484
-- MAGIC   votações o registro ocorreu em outro dia que não o da votação, então a hora do registro não é a hora da votação.
-- MAGIC - `pct_das_votacoes_do_grupo` = parcela de cada dia dentro do total do grupo (soma ~100 por grupo).
-- MAGIC - `taxa_aprovacao_pct` = aprovadas / (aprovadas + rejeitadas) x 100, sem contar as votações sem resultado.
-- MAGIC
-- MAGIC **Dependência.** `03_silver.sql` executado. Sem parâmetro; `CREATE OR REPLACE` sobre a Silver inteira.
-- MAGIC
-- MAGIC **Reconciliação.** Somas da Gold contra a Silver, no total e para o Plenário. Divergência faz o notebook falhar.

-- COMMAND ----------

CREATE OR REPLACE TABLE lakehouse_camara.gold.votacoes_dia_semana (
  dia_semana_num              INT    COMMENT 'Dia da semana em ISO: 1 = segunda-feira ... 7 = domingo',
  dia_semana                  STRING COMMENT 'Nome do dia da semana em português',
  grupo_orgao                 STRING COMMENT 'Plenário (sigla PLEN) ou Demais órgãos (todos os outros)',
  votacoes                    BIGINT COMMENT 'Total de votações naquele dia da semana e grupo',
  aprovadas                   BIGINT COMMENT 'Votações com resultado aprovado (aprovacao = 1)',
  rejeitadas                  BIGINT COMMENT 'Votações com resultado rejeitado (aprovacao = 0)',
  sem_resultado               BIGINT COMMENT 'Votações em que a API não informa o resultado (aprovacao nula)',
  taxa_aprovacao_pct          DOUBLE COMMENT 'Aprovadas / (aprovadas + rejeitadas) x 100, com 2 casas. Ignora sem_resultado. Nula se não houve votação com resultado',
  pct_das_votacoes_do_grupo   DOUBLE COMMENT 'Parcela do dia no total de votações do grupo, em %, com 2 casas (a soma por grupo é ~100, com diferença de arredondamento)'
)
USING DELTA
COMMENT 'Gold: votações da Câmara por dia da semana e grupo de órgão (Plenário x demais). Grão: um dia da semana em um grupo. Fonte: lakehouse_camara.silver.votacoes.';

-- COMMAND ----------

INSERT INTO lakehouse_camara.gold.votacoes_dia_semana
SELECT
  dia_semana_num,
  CASE dia_semana_num
    WHEN 1 THEN 'Segunda-feira' WHEN 2 THEN 'Terça-feira'  WHEN 3 THEN 'Quarta-feira'
    WHEN 4 THEN 'Quinta-feira'  WHEN 5 THEN 'Sexta-feira'  WHEN 6 THEN 'Sábado'
    ELSE 'Domingo' END                                                     AS dia_semana,
  grupo_orgao,
  COUNT(*)                                                                 AS votacoes,
  COUNT_IF(aprovacao = 1)                                                  AS aprovadas,
  COUNT_IF(aprovacao = 0)                                                  AS rejeitadas,
  COUNT_IF(aprovacao IS NULL)                                              AS sem_resultado,
  CAST(ROUND(100.0 * COUNT_IF(aprovacao = 1)
             / NULLIF(COUNT_IF(aprovacao IN (0, 1)), 0), 2) AS DOUBLE)     AS taxa_aprovacao_pct,
  CAST(ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY grupo_orgao), 2) AS DOUBLE)
                                                                           AS pct_das_votacoes_do_grupo
FROM (
  SELECT
    weekday(data_votacao) + 1                                              AS dia_semana_num,
    CASE WHEN sigla_orgao = 'PLEN' THEN 'Plenário' ELSE 'Demais órgãos' END AS grupo_orgao,
    aprovacao
  FROM lakehouse_camara.silver.votacoes
) AS base
GROUP BY dia_semana_num, grupo_orgao;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Reconciliação contra a Silver (soma dos valores)

-- COMMAND ----------

WITH gold AS (
  SELECT SUM(votacoes) AS votacoes, SUM(aprovadas) AS aprovadas,
         SUM(rejeitadas) AS rejeitadas, SUM(sem_resultado) AS sem_resultado,
         SUM(CASE WHEN grupo_orgao = 'Plenário' THEN votacoes ELSE 0 END) AS votacoes_plenario
  FROM lakehouse_camara.gold.votacoes_dia_semana
),
silver AS (
  SELECT COUNT(*)                          AS votacoes,
         COUNT_IF(aprovacao = 1)           AS aprovadas,
         COUNT_IF(aprovacao = 0)           AS rejeitadas,
         COUNT_IF(aprovacao IS NULL)       AS sem_resultado,
         COUNT_IF(sigla_orgao = 'PLEN')    AS votacoes_plenario
  FROM lakehouse_camara.silver.votacoes
)
SELECT 'votações' AS metrica, g.votacoes AS gold, s.votacoes AS silver,
       CASE WHEN g.votacoes = s.votacoes THEN 'OK' ELSE raise_error('Reconciliação falhou: votações') END AS conferencia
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
FROM gold g CROSS JOIN silver s
UNION ALL
SELECT 'votações do Plenário', g.votacoes_plenario, s.votacoes_plenario,
       CASE WHEN g.votacoes_plenario = s.votacoes_plenario THEN 'OK' ELSE raise_error('Reconciliação falhou: Plenário') END
FROM gold g CROSS JOIN silver s;

-- COMMAND ----------

-- Coerência interna: a parcela por dia soma ~100 em cada grupo (tolerância de 0,1 por arredondamento de 2 casas)
-- e aprovadas + rejeitadas + sem resultado = votações em toda linha.
SELECT grupo_orgao,
       ROUND(SUM(pct_das_votacoes_do_grupo), 2) AS soma_pct,
       COUNT_IF(aprovadas + rejeitadas + sem_resultado <> votacoes) AS linhas_incoerentes,
       CASE WHEN ABS(SUM(pct_das_votacoes_do_grupo) - 100) < 0.1
                 AND COUNT_IF(aprovadas + rejeitadas + sem_resultado <> votacoes) = 0 THEN 'OK'
            ELSE raise_error('Gold com parcelas ou linhas incoerentes') END AS conferencia
FROM lakehouse_camara.gold.votacoes_dia_semana
GROUP BY grupo_orgao;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Amostra: a tabela inteira, na ordem da semana

-- COMMAND ----------

SELECT *
FROM lakehouse_camara.gold.votacoes_dia_semana
ORDER BY grupo_orgao DESC, dia_semana_num;