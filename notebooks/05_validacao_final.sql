-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 05 · Validação final do pipeline
-- MAGIC
-- MAGIC **Objetivo.** Conferir, depois que Landing, Bronze, Silver e Gold rodaram, que as camadas são consistentes
-- MAGIC entre si, que o contrato está documentado e que o último MERGE da Silver não mexeu em nenhuma linha.
-- MAGIC Qualquer checagem que falhar interrompe o notebook com erro, e portanto o Job falha.
-- MAGIC
-- MAGIC **Parâmetro (widget).** `ano`: o ano cuja Bronze será comparada com a Silver.
-- MAGIC
-- MAGIC **Dependências.** Notebooks 01 a 04b executados (no Job, esta é a última task).
-- MAGIC
-- MAGIC **O que é verificado.**
-- MAGIC 1. Bronze do ano = Silver do ano (linhas) e rastreabilidade preenchida.
-- MAGIC 2. Silver: chave única, sem nulos nas colunas obrigatórias, sem data de votação no futuro.
-- MAGIC 3. Gold: as somas das duas tabelas batem com a Silver.
-- MAGIC 4. Contrato: nenhuma tabela ou coluna de `silver` e `gold` sem comentário.
-- MAGIC 5. Idempotência: o último MERGE do histórico Delta da Silver inseriu e atualizou 0 linhas.

-- COMMAND ----------

CREATE WIDGET TEXT ano DEFAULT '2025';

-- COMMAND ----------

-- MAGIC %python
-- MAGIC ano = dbutils.widgets.get("ano").strip()
-- MAGIC if not (ano.isdigit() and len(ano) == 4):
-- MAGIC     raise ValueError(f"Parâmetro 'ano' inválido: {ano!r}. Use quatro dígitos, por exemplo 2025.")
-- MAGIC tabela = f"lakehouse_camara.bronze.votacoes_{ano}"
-- MAGIC if not spark.catalog.tableExists(tabela):
-- MAGIC     raise RuntimeError(f"A tabela {tabela} não existe. Rode a Bronze com ano={ano} antes da validação.")
-- MAGIC spark.sql(f"CREATE OR REPLACE TEMP VIEW bronze_origem AS SELECT * FROM {tabela}")
-- MAGIC print(f"Origem: {tabela}")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Consistência entre as camadas e integridade

-- COMMAND ----------

WITH checagens AS (
  SELECT 'C1 Bronze = Silver (linhas do ano)' AS checagem,
         (SELECT COUNT(*) FROM bronze_origem) AS esperado,
         (SELECT COUNT(*) FROM lakehouse_camara.silver.votacoes
            WHERE ano_fatia = (SELECT MIN(_ano_fatia) FROM bronze_origem)) AS obtido
  UNION ALL
  SELECT 'C2 Bronze sem linha sem arquivo de origem', 0,
         (SELECT COUNT_IF(_arquivo_origem IS NULL) FROM bronze_origem)
  UNION ALL
  SELECT 'C3 Silver: ids repetidos', 0,
         (SELECT COUNT(*) - COUNT(DISTINCT id) FROM lakehouse_camara.silver.votacoes)
  UNION ALL
  SELECT 'C4 Silver: nulos em id, data, versão, órgão ou resultado', 0,
         (SELECT COUNT_IF(id IS NULL OR data_votacao IS NULL OR versao IS NULL
                          OR sigla_orgao IS NULL OR resultado IS NULL)
          FROM lakehouse_camara.silver.votacoes)
  UNION ALL
  SELECT 'C5 Silver: votação com data no futuro', 0,
         (SELECT COUNT_IF(data_votacao > current_date()) FROM lakehouse_camara.silver.votacoes)
  UNION ALL
  SELECT 'C6 Gold órgão/mês: soma de votações = Silver',
         (SELECT COUNT(*) FROM lakehouse_camara.silver.votacoes),
         (SELECT SUM(votacoes) FROM lakehouse_camara.gold.votacoes_orgao_mes)
  UNION ALL
  SELECT 'C7 Gold dia da semana: soma de votações = Silver',
         (SELECT COUNT(*) FROM lakehouse_camara.silver.votacoes),
         (SELECT SUM(votacoes) FROM lakehouse_camara.gold.votacoes_dia_semana)
  UNION ALL
  SELECT 'C8 Gold órgão/mês: soma de aprovadas = Silver',
         (SELECT COUNT_IF(aprovacao = 1) FROM lakehouse_camara.silver.votacoes),
         (SELECT SUM(aprovadas) FROM lakehouse_camara.gold.votacoes_orgao_mes)
  UNION ALL
  SELECT 'C9 Gold dia da semana: soma de aprovadas = Silver',
         (SELECT COUNT_IF(aprovacao = 1) FROM lakehouse_camara.silver.votacoes),
         (SELECT SUM(aprovadas) FROM lakehouse_camara.gold.votacoes_dia_semana)
)
SELECT checagem, esperado, obtido,
       CASE WHEN esperado = obtido THEN 'OK'
            ELSE raise_error(concat('Validação falhou: ', checagem, ' (esperado ', esperado, ', obtido ', obtido, ')'))
       END AS status
FROM checagens
ORDER BY checagem;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Contrato documentado: nada sem comentário em `silver` e `gold`

-- COMMAND ----------

WITH checagens AS (
  SELECT 'C10 Tabelas sem comentário em silver e gold' AS checagem, 0 AS esperado,
         (SELECT COUNT(*) FROM lakehouse_camara.information_schema.tables
            WHERE table_schema IN ('silver', 'gold')
              AND (comment IS NULL OR TRIM(comment) = '')) AS obtido
  UNION ALL
  SELECT 'C11 Colunas sem comentário em silver e gold', 0,
         (SELECT COUNT(*) FROM lakehouse_camara.information_schema.columns
            WHERE table_schema IN ('silver', 'gold')
              AND (comment IS NULL OR TRIM(comment) = ''))
)
SELECT checagem, esperado, obtido,
       CASE WHEN esperado = obtido THEN 'OK'
            ELSE raise_error(concat('Validação falhou: ', checagem, ' (', obtido, ' sem comentário)'))
       END AS status
FROM checagens;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Idempotência: histórico Delta da Silver
-- MAGIC
-- MAGIC O `03_silver.sql` roda o MERGE duas vezes seguidas. O **último** MERGE do histórico, portanto, é o repetido
-- MAGIC e precisa ter inserido e atualizado 0 linhas.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC historico = spark.sql("DESCRIBE HISTORY lakehouse_camara.silver.votacoes").filter("operation = 'MERGE'")
-- MAGIC ultimos = historico.orderBy("version", ascending=False).limit(2).collect()
-- MAGIC if not ultimos:
-- MAGIC     raise RuntimeError("Nenhum MERGE no histórico da Silver: rode o notebook 03_silver.sql antes.")
-- MAGIC
-- MAGIC print("Dois MERGEs mais recentes da Silver (versão Delta, momento, métricas):")
-- MAGIC for linha in ultimos:
-- MAGIC     m = linha["operationMetrics"]
-- MAGIC     print(f"  versão {linha['version']} | {linha['timestamp']} | "
-- MAGIC           f"inseridas={m.get('numTargetRowsInserted')} atualizadas={m.get('numTargetRowsUpdated')} "
-- MAGIC           f"removidas={m.get('numTargetRowsDeleted')} linhas_origem={m.get('numSourceRows')}")
-- MAGIC
-- MAGIC ultimo = ultimos[0]["operationMetrics"]
-- MAGIC inseridas = ultimo.get("numTargetRowsInserted")
-- MAGIC atualizadas = ultimo.get("numTargetRowsUpdated")
-- MAGIC if inseridas is None or atualizadas is None:
-- MAGIC     raise RuntimeError(f"Métricas do MERGE não encontradas no histórico: {dict(ultimo)}")
-- MAGIC if int(inseridas) != 0 or int(atualizadas) != 0:
-- MAGIC     raise RuntimeError(f"O último MERGE não foi idempotente: inseridas={inseridas}, atualizadas={atualizadas}")
-- MAGIC print("\nIdempotência: OK (o último MERGE inseriu 0 e atualizou 0 linhas)")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Resumo das camadas

-- COMMAND ----------

SELECT 'Bronze (ano do widget)' AS camada, COUNT(*) AS linhas FROM bronze_origem
UNION ALL SELECT 'Silver (todos os anos)', COUNT(*) FROM lakehouse_camara.silver.votacoes
UNION ALL SELECT 'Gold votacoes_orgao_mes', COUNT(*) FROM lakehouse_camara.gold.votacoes_orgao_mes
UNION ALL SELECT 'Gold votacoes_dia_semana', COUNT(*) FROM lakehouse_camara.gold.votacoes_dia_semana;