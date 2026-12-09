# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 · Bronze: Landing (JSON) → tabela Delta
# MAGIC
# MAGIC **Objetivo.** Disponibilizar em Delta o dado bruto que está na Landing, sem transformá-lo.
# MAGIC Tipos, nulos e duplicatas ficam para a Silver.
# MAGIC
# MAGIC **Notebook único e reutilizável.** Serve para qualquer ano sem mudar uma linha de código.
# MAGIC
# MAGIC **Parâmetro (widget).** `ano`. Dele saem, automaticamente:
# MAGIC - a pasta de origem: `/Volumes/lakehouse_camara/bronze/landing/votacoes/ano=<ano>/`
# MAGIC - a tabela de destino: `lakehouse_camara.bronze.votacoes_<ano>`
# MAGIC
# MAGIC Ninguém escolhe caminho nem tabela à mão.
# MAGIC
# MAGIC **O que a Bronze guarda.**
# MAGIC - Uma linha por votação, com os campos da API como vieram (o JSON original continua intacto na Landing).
# MAGIC - Metadados de ingestão: `_arquivo_origem` (arquivo de onde veio a linha), `_ingerido_em`,
# MAGIC   `_ano_fatia` e `_origem` (API e endpoint).
# MAGIC
# MAGIC **Reprocessamento.** Cada execução recria a tabela do ano (`overwrite`), então rodar de novo
# MAGIC com a mesma Landing dá o mesmo conteúdo (só muda `_ingerido_em`).
# MAGIC
# MAGIC **Conferência.** Linhas da Bronze = total gravado na Landing = total informado pela API
# MAGIC (lidos do `_manifesto.json`). Arquivos distintos lidos = páginas gravadas.
# MAGIC
# MAGIC **Dependência.** `01_extracao_landing.py` executado para o mesmo `ano`.

# COMMAND ----------

dbutils.widgets.text("ano", "2025", "Ano da fatia")
ANO = dbutils.widgets.get("ano").strip()
if not (ANO.isdigit() and len(ANO) == 4):
    raise ValueError(f"Parâmetro 'ano' inválido: {ANO!r}. Use quatro dígitos, por exemplo 2025.")

CATALOGO = "lakehouse_camara"
PASTA_LANDING = f"/Volumes/{CATALOGO}/bronze/landing/votacoes/ano={ANO}"
TABELA_BRONZE = f"{CATALOGO}.bronze.votacoes_{ANO}"
ORIGEM = "API Dados Abertos da Câmara dos Deputados v2, endpoint /votacoes"

print(f"Ano            : {ANO}")
print(f"Landing        : {PASTA_LANDING}")
print(f"Tabela Bronze  : {TABELA_BRONZE}")

# COMMAND ----------

import json
import os

from pyspark.sql import functions as F

caminho_manifesto = f"{PASTA_LANDING}/_manifesto.json"
if not os.path.exists(caminho_manifesto):
    raise FileNotFoundError(
        f"Não encontrei {caminho_manifesto}. Rode o notebook 01_extracao_landing com ano={ANO} antes da Bronze."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Leitura da Landing e gravação em Delta

# COMMAND ----------

# Cada arquivo é uma página da API: {"dados": [votações...], "links": [...]}.
# O glob lê só as páginas e deixa de fora o _manifesto.json.
paginas = (
    spark.read.option("multiLine", True)
    .json(f"{PASTA_LANDING}/trimestre=*/pagina_*.json")
)

bronze = (
    paginas.select(
        F.col("_metadata.file_path").alias("_arquivo_origem"),
        F.explode("dados").alias("votacao"),
    )
    .select("votacao.*", "_arquivo_origem")
    .withColumn("_ingerido_em", F.current_timestamp())
    .withColumn("_ano_fatia", F.lit(int(ANO)))
    .withColumn("_origem", F.lit(ORIGEM))
)

(
    bronze.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TABELA_BRONZE)
)

spark.sql(
    f"COMMENT ON TABLE {TABELA_BRONZE} IS "
    f"'Bronze: votações da Câmara do ano {ANO}, como vieram da API (uma linha por votação), mais metadados de ingestão (colunas com prefixo _)'"
)
print(f"Tabela {TABELA_BRONZE} gravada.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência: Bronze contra a Landing e contra a API

# COMMAND ----------

with open(caminho_manifesto, encoding="utf-8") as arquivo:
    manifesto = json.load(arquivo)

tabela = spark.table(TABELA_BRONZE)
linhas_bronze = tabela.count()
ids_distintos = tabela.select("id").distinct().count()
arquivos_lidos = tabela.select("_arquivo_origem").distinct().count()
paginas_gravadas = sum(j["paginas"] for j in manifesto["janelas"])

conferencias = [
    ("linhas Bronze = linhas gravadas na Landing", linhas_bronze, manifesto["total_ano_landing"]),
    ("linhas Bronze = total informado pela API", linhas_bronze, manifesto["total_ano_api"]),
    ("arquivos lidos = páginas gravadas na Landing", arquivos_lidos, paginas_gravadas),
]

print(f"Extração de referência (manifesto): {manifesto['extraido_em_utc']}")
print(f"ids distintos na Bronze: {ids_distintos} (a unicidade da chave é tratada na Silver)\n")
falhas = []
for descricao, obtido, esperado in conferencias:
    ok = obtido == esperado
    print(f"{'OK ' if ok else 'ERRO'}  {descricao}: {obtido} x {esperado}")
    if not ok:
        falhas.append(descricao)

if falhas:
    raise RuntimeError("Conferência da Bronze falhou: " + "; ".join(falhas))
print("\nConferência da Bronze: OK")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Amostra e esquema (para conhecer o dado antes da Silver)

# COMMAND ----------

tabela.printSchema()
display(tabela.limit(5))