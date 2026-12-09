-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 · Silver: tipagem, qualidade e MERGE idempotente
-- MAGIC
-- MAGIC **Objetivo.** Transformar a Bronze (dado como veio da API) em `lakehouse_camara.silver.votacoes`:
-- MAGIC colunas tipadas e documentadas, regras de qualidade medidas e um `MERGE` que não duplica nem
-- MAGIC reescreve linhas que não mudaram.
-- MAGIC
-- MAGIC **Parâmetro (widget).** `ano`: lê `lakehouse_camara.bronze.votacoes_<ano>`.
-- MAGIC
-- MAGIC **Dependência.** `02_bronze.py` executado para o mesmo `ano`.
-- MAGIC
-- MAGIC ## Contrato de dados
-- MAGIC - **Grão:** uma linha por votação.
-- MAGIC - **Chave:** `id` (texto da API, por exemplo `2332174-59`).
-- MAGIC - **Versão:** `versao` = `dataHoraRegistro` da API. Quando ele vem vazio, `versao` = a data da votação às 00:00.
-- MAGIC   A API não tem um campo "atualizado em"; esta é uma escolha documentada. Um registro com `dataHoraRegistro`
-- MAGIC   é sempre mais novo que o mesmo registro sem ele.
-- MAGIC - **MERGE:** insere ids novos e só atualiza quando `versao` recebida > `versao` armazenada.
-- MAGIC
-- MAGIC ## Regras de qualidade (escritas a partir do perfil da Bronze 2025)
-- MAGIC | Regra | O que verifica | Perfil de 2025 | Tratamento |
-- MAGIC |---|---|---|---|
-- MAGIC | R1 | `id` não nulo | 0 nulos | **Falha o Job.** A chave é o contrato com a API; id vazio indica mudança de formato e não deve ser descartado em silêncio. |
-- MAGIC | R2 | `id` sem repetição | 13.635 ids distintos em 13.635 linhas | **Mantém a versão mais recente** e descarta as outras (repetição é esperada ao reextrair). |
-- MAGIC | R3 | `data` existe e está no ano da fatia | 0 fora de 2025 | **Falha o Job.** Data fora do ano indica falha na janela de extração (a API já errou intervalos que cruzam anos). |
-- MAGIC | R4 | `dataHoraRegistro` preenchido (é a versão) | **64 nulos** | **Mantém com marca** `R4_registro_ausente`; a versão usa a data da votação. |
-- MAGIC | R5 | `dataHoraRegistro` não está no futuro | 0 no futuro | **Mantém com marca** `R5_registro_futuro`. |
-- MAGIC | R6 | `aprovacao` é 0, 1 ou nula | só 1, 0 e nula | Valor fora do domínio **vira nulo com marca** `R6_aprovacao_fora_do_dominio`. |
-- MAGIC
-- MAGIC `aprovacao` nula (107 votações em 2025) **não é violação**: a API não informa resultado. Fica nula e
-- MAGIC `resultado` = `Sem resultado`; trocar por 0 inventaria uma rejeição.
-- MAGIC
-- MAGIC Também no perfil: em 484 votações o dia do registro difere do dia da votação. Isso não é erro, mas
-- MAGIC mostra que a hora do registro não é a hora da votação. A coluna `registro_no_dia_da_votacao` guarda isso.

-- COMMAND ----------

CREATE WIDGET TEXT ano DEFAULT '2025';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Origem: liga o widget à tabela Bronze do ano
-- MAGIC (única célula em Python: o nome da tabela precisa ser montado a partir do widget)

-- COMMAND ----------

-- MAGIC %python
-- MAGIC ano = dbutils.widgets.get("ano").strip()
-- MAGIC if not (ano.isdigit() and len(ano) == 4):
-- MAGIC     raise ValueError(f"Parâmetro 'ano' inválido: {ano!r}. Use quatro dígitos, por exemplo 2025.")
-- MAGIC tabela = f"lakehouse_camara.bronze.votacoes_{ano}"
-- MAGIC if not spark.catalog.tableExists(tabela):
-- MAGIC     raise RuntimeError(f"A tabela {tabela} não existe. Rode o notebook 02_bronze com ano={ano} antes da Silver.")
-- MAGIC spark.sql(f"CREATE OR REPLACE TEMP VIEW bronze_origem AS SELECT * FROM {tabela}")
-- MAGIC print(f"Origem: {tabela}")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Contrato: tabelas da Silver (schema explícito e comentários)

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS lakehouse_camara.silver.votacoes (
  id                          STRING    NOT NULL COMMENT 'Chave: identificador da votação na API (texto, ex.: 2332174-59)',
  data_votacao                DATE      NOT NULL COMMENT 'Data da votação (campo data da API)',
  data_hora_registro          TIMESTAMP          COMMENT 'Data e hora em que a API registrou a votação (horário de Brasília, sem fuso). Nulo quando a API não informa',
  versao                      TIMESTAMP NOT NULL COMMENT 'Critério de versão do MERGE: data_hora_registro ou, se nulo, a data da votação às 00:00',
  registro_no_dia_da_votacao  BOOLEAN            COMMENT 'Verdadeiro se o registro ocorreu no mesmo dia da votação; nulo se não há data_hora_registro. A hora do registro só reflete a hora da votação quando verdadeiro',
  sigla_orgao                 STRING    NOT NULL COMMENT 'Sigla do órgão onde a votação ocorreu (PLEN, CCJC, comissões especiais etc.)',
  aprovacao                   INT                COMMENT '1 = aprovada, 0 = rejeitada, nulo = a API não informa resultado',
  resultado                   STRING    NOT NULL COMMENT 'Aprovada, Rejeitada ou Sem resultado, derivado de aprovacao',
  descricao                   STRING             COMMENT 'Texto da votação, como informado pela API',
  proposicao_objeto           STRING             COMMENT 'Proposição votada, quando existe',
  uri_proposicao_objeto       STRING             COMMENT 'URI da proposição votada, quando existe',
  uri_orgao                   STRING             COMMENT 'URI do órgão na API',
  uri_evento                  STRING             COMMENT 'URI do evento (sessão ou reunião) na API',
  alerta_qualidade            STRING             COMMENT 'Regras de qualidade marcadas na linha, separadas por ponto e vírgula; nulo quando não há alerta',
  ano_fatia                   INT       NOT NULL COMMENT 'Ano da fatia da API usada na extração',
  arquivo_origem              STRING             COMMENT 'Arquivo da Landing de onde a linha veio (rastreabilidade)',
  ingerido_em                 TIMESTAMP          COMMENT 'Momento em que a Bronze ingeriu a linha'
)
USING DELTA
COMMENT 'Silver: votações da Câmara dos Deputados. Grão: uma linha por votação (chave id). Atualizada por MERGE só quando a versão recebida é mais recente.';

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS lakehouse_camara.silver.qualidade_votacoes (
  ano_fatia    INT       COMMENT 'Ano da fatia avaliada',
  regra        STRING    COMMENT 'Código da regra (R1 a R6)',
  descricao    STRING    COMMENT 'O que a regra verifica',
  violacoes    BIGINT    COMMENT 'Quantidade de linhas da Bronze que violam a regra',
  tratamento   STRING    COMMENT 'O que o notebook faz com as linhas que violam',
  executado_em TIMESTAMP COMMENT 'Momento da verificação'
)
USING DELTA
COMMENT 'Registro das verificações de qualidade da Silver. Uma linha por regra a cada execução.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Conversões (a Bronze fica intacta; aqui só se converte e padroniza)

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW votacoes_preparadas AS
SELECT
  CAST(id AS STRING)                                       AS id,
  TRY_CAST(data AS DATE)                                   AS data_votacao,
  TRY_CAST(dataHoraRegistro AS TIMESTAMP)                  AS data_hora_registro,
  NULLIF(TRIM(CAST(siglaOrgao AS STRING)), '')             AS sigla_orgao,
  TRY_CAST(aprovacao AS INT)                               AS aprovacao_original,
  NULLIF(TRIM(CAST(descricao AS STRING)), '')              AS descricao,
  NULLIF(TRIM(CAST(proposicaoObjeto AS STRING)), '')       AS proposicao_objeto,
  NULLIF(TRIM(CAST(uriProposicaoObjeto AS STRING)), '')    AS uri_proposicao_objeto,
  NULLIF(TRIM(CAST(uriOrgao AS STRING)), '')               AS uri_orgao,
  NULLIF(TRIM(CAST(uriEvento AS STRING)), '')              AS uri_evento,
  CAST(_ano_fatia AS INT)                                  AS ano_fatia,
  CAST(_arquivo_origem AS STRING)                          AS arquivo_origem,
  CAST(_ingerido_em AS TIMESTAMP)                          AS ingerido_em
FROM bronze_origem;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Data quality: quantas linhas violam cada regra

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW resultado_qualidade AS
SELECT MIN(ano_fatia) AS ano_fatia, 'R1' AS regra,
       'id não nulo' AS descricao,
       COUNT_IF(id IS NULL) AS violacoes,
       'Falha o Job' AS tratamento
FROM votacoes_preparadas
UNION ALL
SELECT MIN(ano_fatia), 'R2',
       'id sem repetição',
       COUNT_IF(id IS NOT NULL) - COUNT(DISTINCT id),
       'Mantém a versão mais recente e descarta as outras'
FROM votacoes_preparadas
UNION ALL
SELECT MIN(ano_fatia), 'R3',
       'data existe e está no ano da fatia',
       COUNT_IF(data_votacao IS NULL OR YEAR(data_votacao) <> ano_fatia),
       'Falha o Job'
FROM votacoes_preparadas
UNION ALL
SELECT MIN(ano_fatia), 'R4',
       'dataHoraRegistro preenchido (é a versão)',
       COUNT_IF(data_hora_registro IS NULL),
       'Mantém com marca R4; versão = data da votação às 00:00'
FROM votacoes_preparadas
UNION ALL
SELECT MIN(ano_fatia), 'R5',
       'dataHoraRegistro não está no futuro',
       COUNT_IF(data_hora_registro > current_timestamp()),
       'Mantém com marca R5'
FROM votacoes_preparadas
UNION ALL
SELECT MIN(ano_fatia), 'R6',
       'aprovacao é 0, 1 ou nula',
       COUNT_IF(aprovacao_original IS NOT NULL AND aprovacao_original NOT IN (0, 1)),
       'Vira nulo com marca R6'
FROM votacoes_preparadas;

-- COMMAND ----------

-- Registra o resultado (uma linha por regra a cada execução)
INSERT INTO lakehouse_camara.silver.qualidade_votacoes
SELECT ano_fatia, regra, descricao, violacoes, tratamento, current_timestamp()
FROM resultado_qualidade;

-- COMMAND ----------

SELECT regra, descricao, violacoes, tratamento
FROM resultado_qualidade
ORDER BY regra;

-- COMMAND ----------

-- Regras cujo tratamento é "Falha o Job": se alguma tiver violação, o notebook para aqui com erro
SELECT regra,
       CASE WHEN violacoes > 0
            THEN raise_error(concat('Regra ', regra, ' violada em ', violacoes, ' linha(s): ', descricao))
            ELSE 'OK' END AS verificacao
FROM resultado_qualidade
WHERE tratamento LIKE 'Falha%'
ORDER BY regra;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Decisão de escopo: o que entra na Silver
-- MAGIC
-- MAGIC **Regra.** Entra toda linha da Bronze com id (R1 garante). Linhas repetidas pelo mesmo id (R2) contam
-- MAGIC uma vez, com a versão mais recente. Nenhuma linha é descartada por valor nulo ou marcado: R4, R5 e R6 só
-- MAGIC marcam. **Justificativa:** descartar votações com `dataHoraRegistro` ou `aprovacao` nulos tiraria dados
-- MAGIC reais das análises; é melhor mantê-los e deixar o estado explícito (`alerta_qualidade`, `Sem resultado`).
-- MAGIC
-- MAGIC **Esperado para 2025, pelo perfil:** 13.635 recebidas, 0 descartadas, 13.635 válidas. A contagem real aparece abaixo.

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW votacoes_para_merge AS
WITH base AS (
  SELECT
    id,
    data_votacao,
    data_hora_registro,
    COALESCE(data_hora_registro, CAST(data_votacao AS TIMESTAMP))        AS versao,
    CASE WHEN data_hora_registro IS NULL THEN NULL
         ELSE DATE(data_hora_registro) = data_votacao END                AS registro_no_dia_da_votacao,
    sigla_orgao,
    CASE WHEN aprovacao_original IN (0, 1) THEN aprovacao_original END   AS aprovacao,
    descricao,
    proposicao_objeto,
    uri_proposicao_objeto,
    uri_orgao,
    uri_evento,
    NULLIF(concat_ws(';',
      CASE WHEN data_hora_registro IS NULL THEN 'R4_registro_ausente' END,
      CASE WHEN data_hora_registro > current_timestamp() THEN 'R5_registro_futuro' END,
      CASE WHEN aprovacao_original IS NOT NULL AND aprovacao_original NOT IN (0, 1)
           THEN 'R6_aprovacao_fora_do_dominio' END), '')                 AS alerta_qualidade,
    ano_fatia,
    arquivo_origem,
    ingerido_em
  FROM votacoes_preparadas
  WHERE id IS NOT NULL
),
ranqueadas AS (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY id ORDER BY versao DESC, ingerido_em DESC) AS ordem_na_chave
  FROM base
)
SELECT
  id,
  data_votacao,
  data_hora_registro,
  versao,
  registro_no_dia_da_votacao,
  sigla_orgao,
  aprovacao,
  CASE aprovacao WHEN 1 THEN 'Aprovada' WHEN 0 THEN 'Rejeitada' ELSE 'Sem resultado' END AS resultado,
  descricao,
  proposicao_objeto,
  uri_proposicao_objeto,
  uri_orgao,
  uri_evento,
  alerta_qualidade,
  ano_fatia,
  arquivo_origem,
  ingerido_em
FROM ranqueadas
WHERE ordem_na_chave = 1;

-- COMMAND ----------

SELECT
  (SELECT COUNT(*) FROM bronze_origem)                                         AS recebidas_na_bronze,
  (SELECT COUNT(*) FROM votacoes_para_merge)                                   AS validas_para_a_silver,
  (SELECT COUNT(*) FROM bronze_origem) - (SELECT COUNT(*) FROM votacoes_para_merge) AS descartadas,
  (SELECT COUNT(*) FROM votacoes_para_merge WHERE alerta_qualidade IS NOT NULL) AS mantidas_com_marca;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. MERGE por chave, com condição de versão
-- MAGIC
-- MAGIC Atualiza só se `versao` recebida > `versao` armazenada; insere ids que ainda não existem.
-- MAGIC A saída traz `num_affected_rows`, `num_updated_rows`, `num_deleted_rows` e `num_inserted_rows`.

-- COMMAND ----------

MERGE INTO lakehouse_camara.silver.votacoes AS t
USING votacoes_para_merge AS s
ON t.id = s.id
WHEN MATCHED AND s.versao > t.versao THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 7. Prova de idempotência: o mesmo MERGE, com os mesmos dados
-- MAGIC
-- MAGIC **Esperado:** `num_affected_rows`, `num_updated_rows` e `num_inserted_rows` iguais a **0**.
-- MAGIC Na primeira vez que o notebook roda, o MERGE da seção 6 insere todas as linhas e este mexe em 0.
-- MAGIC Em execuções seguintes, os dois mexem em 0.

-- COMMAND ----------

MERGE INTO lakehouse_camara.silver.votacoes AS t
USING votacoes_para_merge AS s
ON t.id = s.id
WHEN MATCHED AND s.versao > t.versao THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 8. Conferência da Silver contra a Bronze

-- COMMAND ----------

WITH conf AS (
  SELECT
    (SELECT COUNT(*) FROM bronze_origem)                                                   AS linhas_bronze,
    (SELECT COUNT(*) FROM votacoes_para_merge)                                             AS validas,
    (SELECT COUNT(*) FROM lakehouse_camara.silver.votacoes
       WHERE ano_fatia = (SELECT MIN(ano_fatia) FROM votacoes_para_merge))                 AS linhas_silver_do_ano,
    (SELECT COUNT(DISTINCT id) FROM lakehouse_camara.silver.votacoes
       WHERE ano_fatia = (SELECT MIN(ano_fatia) FROM votacoes_para_merge))                 AS ids_distintos_silver
)
SELECT
  linhas_bronze,
  validas,
  linhas_silver_do_ano,
  ids_distintos_silver,
  CASE WHEN validas = linhas_silver_do_ano AND linhas_silver_do_ano = ids_distintos_silver
       THEN 'OK: Silver = linhas válidas da Bronze, sem repetição de id'
       ELSE raise_error('Conferência falhou: Silver difere das linhas válidas da Bronze') END AS conferencia
FROM conf;

-- COMMAND ----------

-- Amostra e distribuição dos resultados
SELECT resultado, COUNT(*) AS votacoes
FROM lakehouse_camara.silver.votacoes
WHERE ano_fatia = (SELECT MIN(ano_fatia) FROM votacoes_para_merge)
GROUP BY resultado
ORDER BY votacoes DESC;