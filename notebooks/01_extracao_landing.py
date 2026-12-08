# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 · Extração: API da Câmara → Landing (Volume do Unity Catalog)
# MAGIC
# MAGIC **Objetivo.** Baixar todas as votações de um ano da API de Dados Abertos da Câmara e guardar
# MAGIC o JSON original, sem alteração, no volume `landing`.
# MAGIC
# MAGIC **Parâmetro (widget).** `ano`: a fatia da API.
# MAGIC
# MAGIC **Processo.**
# MAGIC 1. A API aceita no máximo 3 meses por consulta (HTTP 400 acima disso), então o ano é dividido
# MAGIC    em 4 janelas trimestrais que não se sobrepõem.
# MAGIC 2. Cada janela é paginada (100 itens por página) seguindo o link `next` devolvido pela API.
# MAGIC 3. Cada página é gravada como veio (bytes originais) em
# MAGIC    `/Volumes/lakehouse_camara/bronze/landing/votacoes/ano=AAAA/trimestre=T/pagina_NNN.json`.
# MAGIC 4. Um `_manifesto.json` registra a extração (janelas, totais, horário, URLs).
# MAGIC
# MAGIC **Conferência.** Para cada janela: linhas gravadas = total informado pela API (`X-Total-Count`);
# MAGIC páginas gravadas = páginas esperadas; todas as datas dentro da janela. No ano: ids distintos = linhas.
# MAGIC Qualquer divergência interrompe o notebook com erro (o Job falha).
# MAGIC
# MAGIC **Reprocessamento.** A pasta do ano é apagada e refeita a cada execução, então rodar de novo
# MAGIC não deixa páginas antigas misturadas com as novas.
# MAGIC
# MAGIC **Dependência.** `sql/00_setup_unity_catalog.sql` já executado. A API não exige chave.
# MAGIC
# MAGIC **Fonte:** Dados Abertos da Câmara dos Deputados, API v2.

# COMMAND ----------

dbutils.widgets.text("ano", "2025", "Ano da fatia")
ANO = dbutils.widgets.get("ano").strip()
if not (ANO.isdigit() and len(ANO) == 4):
    raise ValueError(f"Parâmetro 'ano' inválido: {ANO!r}. Use quatro dígitos, por exemplo 2025.")
ANO = int(ANO)
print(f"Fatia: ano {ANO}")

# COMMAND ----------

import calendar
import json
import math
import os
import time
from datetime import date, datetime, timezone

import requests

CATALOGO = "lakehouse_camara"
RAIZ_LANDING = f"/Volumes/{CATALOGO}/bronze/landing/votacoes"
PASTA_ANO = f"{RAIZ_LANDING}/ano={ANO}"

BASE = "https://dadosabertos.camara.leg.br/api/v2"
HEADERS = {"Accept": "application/json", "User-Agent": "lakehouse-camara-projeto-final/1.0"}
ITENS_POR_PAGINA = 100  # máximo aceito pela API
PAUSA_ENTRE_CHAMADAS = 0.3  # segundos: a API não publica limite, então vamos devagar
TENTATIVAS = 3

# COMMAND ----------

# MAGIC %md
# MAGIC ## Funções

# COMMAND ----------


def janelas_trimestrais(ano: int, hoje: date | None = None):
    """Quatro janelas (trimestre, inicio, fim) sem sobreposição.

    Janelas que começam no futuro são ignoradas e a última é cortada em 'hoje',
    para o notebook também funcionar no ano corrente.
    """
    hoje = hoje or date.today()
    janelas = []
    for tri in range(1, 5):
        mes_ini = 3 * (tri - 1) + 1
        mes_fim = mes_ini + 2
        inicio = date(ano, mes_ini, 1)
        fim = date(ano, mes_fim, calendar.monthrange(ano, mes_fim)[1])
        if inicio > hoje:
            continue
        janelas.append((tri, inicio, min(fim, hoje)))
    return janelas


def chamar_api(url: str, params: dict | None = None) -> requests.Response:
    """GET com nova tentativa para erro de rede, 429 e 5xx. Outros erros HTTP interrompem."""
    for tentativa in range(1, TENTATIVAS + 1):
        try:
            resposta = requests.get(url, params=params, headers=HEADERS, timeout=60)
        except requests.exceptions.RequestException as erro:
            if tentativa == TENTATIVAS:
                raise RuntimeError(f"Falha de rede em {url} após {TENTATIVAS} tentativas: {erro}") from erro
            time.sleep(5 * tentativa)
            continue

        if resposta.status_code == 200:
            return resposta
        if resposta.status_code in (429, 500, 502, 503, 504) and tentativa < TENTATIVAS:
            # a API manda 'Retry-After: 30' em toda resposta, então só o usamos neste caso
            espera = min(int(resposta.headers.get("Retry-After", "10") or 10), 60)
            print(f"  HTTP {resposta.status_code}; nova tentativa em {espera}s ({tentativa}/{TENTATIVAS})")
            time.sleep(espera)
            continue
        raise RuntimeError(f"HTTP {resposta.status_code} em {resposta.url}: {resposta.text[:300]}")


def extrair_janela(tri: int, inicio: date, fim: date) -> dict:
    """Baixa todas as páginas de uma janela e grava cada uma, sem alterar, no volume."""
    pasta = f"{PASTA_ANO}/trimestre={tri}"
    os.makedirs(pasta, exist_ok=True)

    url = f"{BASE}/votacoes"
    params = {
        "dataInicio": inicio.isoformat(),
        "dataFim": fim.isoformat(),
        "itens": ITENS_POR_PAGINA,
        "ordem": "ASC",
        "ordenarPor": "dataHoraRegistro",
    }
    url_primeira_pagina = None
    total_api = None
    paginas = 0
    ids = []
    fora_da_janela = 0

    while url:
        resposta = chamar_api(url, params)
        params = None  # o link 'next' já carrega todos os parâmetros
        paginas += 1
        if url_primeira_pagina is None:
            url_primeira_pagina = resposta.url
            cabecalho = resposta.headers.get("X-Total-Count")
            total_api = int(cabecalho) if cabecalho else None

        with open(f"{pasta}/pagina_{paginas:03d}.json", "wb") as arquivo:
            arquivo.write(resposta.content)  # bytes originais, sem reserializar

        corpo = resposta.json()
        for votacao in corpo["dados"]:
            ids.append(votacao["id"])
            dia = str(votacao.get("data") or votacao.get("dataHoraRegistro") or "")[:10]
            if not (inicio.isoformat() <= dia <= fim.isoformat()):
                fora_da_janela += 1

        url = next((l["href"] for l in corpo.get("links", []) if l.get("rel") == "next"), None)
        time.sleep(PAUSA_ENTRE_CHAMADAS)

    return {
        "trimestre": tri,
        "data_inicio": inicio.isoformat(),
        "data_fim": fim.isoformat(),
        "total_api": total_api,
        "linhas_landing": len(ids),
        "paginas": paginas,
        "paginas_esperadas": max(1, math.ceil(total_api / ITENS_POR_PAGINA)) if total_api is not None else None,
        "fora_da_janela": fora_da_janela,
        "url_primeira_pagina": url_primeira_pagina,
        "_ids": ids,
    }


# COMMAND ----------

# MAGIC %md
# MAGIC ## Extração (a pasta do ano é refeita do zero)

# COMMAND ----------

janelas = janelas_trimestrais(ANO)
if not janelas:
    raise ValueError(f"Nenhuma janela para o ano {ANO}: o ano está no futuro.")

dbutils.fs.rm(PASTA_ANO, True)  # reprocessamento limpo: sem páginas antigas misturadas
os.makedirs(PASTA_ANO, exist_ok=True)

extraido_em = datetime.now(timezone.utc).isoformat(timespec="seconds")
resultados = []
for tri, inicio, fim in janelas:
    print(f"Trimestre {tri}: {inicio} a {fim}")
    resultado = extrair_janela(tri, inicio, fim)
    resultados.append(resultado)
    print(f"  total informado pela API: {resultado['total_api']} | gravadas: {resultado['linhas_landing']} "
          f"| páginas: {resultado['paginas']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência da Landing contra a API

# COMMAND ----------

problemas = []
print(f"{'tri':<4}{'API (X-Total-Count)':>20}{'Landing':>10}{'páginas':>9}{'esperadas':>11}{'fora da janela':>16}  status")
for r in resultados:
    erros = []
    if r["total_api"] is None:
        erros.append("a API não informou o total")
    elif r["total_api"] != r["linhas_landing"]:
        erros.append("linhas gravadas diferem do total da API")
    if r["paginas_esperadas"] is not None and r["paginas"] != r["paginas_esperadas"]:
        erros.append("número de páginas inesperado")
    if r["fora_da_janela"]:
        erros.append("há votações fora da janela pedida")
    print(f"{r['trimestre']:<4}{str(r['total_api']):>20}{r['linhas_landing']:>10}{r['paginas']:>9}"
          f"{str(r['paginas_esperadas']):>11}{r['fora_da_janela']:>16}  {'OK' if not erros else '; '.join(erros)}")
    problemas += [f"trimestre {r['trimestre']}: {e}" for e in erros]

todos_ids = [i for r in resultados for i in r["_ids"]]
total_ano_api = sum(r["total_api"] or 0 for r in resultados)
print(f"\nAno {ANO}: API {total_ano_api} | Landing {len(todos_ids)} | ids distintos {len(set(todos_ids))}")
if len(todos_ids) != len(set(todos_ids)):
    problemas.append("há ids repetidos entre as janelas")

if problemas:
    raise RuntimeError("Conferência da Landing falhou:\n- " + "\n- ".join(problemas))
print("Conferência da Landing contra a API: OK")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Manifesto da extração

# COMMAND ----------

manifesto = {
    "api": "Dados Abertos da Câmara dos Deputados, API v2, endpoint /votacoes",
    "ano": ANO,
    "extraido_em_utc": extraido_em,
    "total_ano_api": total_ano_api,
    "total_ano_landing": len(todos_ids),
    "ids_distintos": len(set(todos_ids)),
    "janelas": [{k: v for k, v in r.items() if k != "_ids"} for r in resultados],
}
with open(f"{PASTA_ANO}/_manifesto.json", "w", encoding="utf-8") as arquivo:
    json.dump(manifesto, arquivo, ensure_ascii=False, indent=2)

print(f"Manifesto gravado em {PASTA_ANO}/_manifesto.json")
display(dbutils.fs.ls(PASTA_ANO))