# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Sondagem da API: Dados Abertos da Câmara (Votações)
# MAGIC
# MAGIC **Objetivo.** Antes de escrever qualquer camada, olhar o dado real da API: a rede do
# MAGIC Free Edition alcança o servidor, qual é o total que a API informa, quais campos vêm
# MAGIC em cada votação, quais campos têm nulo e qual formato têm as datas.
# MAGIC
# MAGIC **Este notebook não grava nada** (não cria catálogo, tabela nem arquivo). Ele só lê a API
# MAGIC e imprime um resumo no final, que serve de base para as regras de qualidade e para o contrato da Silver.
# MAGIC
# MAGIC **Parâmetro.** `ano`: fatia da API. Use um ano fechado (ex.: 2025) para o resultado ser estável.
# MAGIC A sondagem olha só o 1º trimestre, porque a API limita cada consulta a 3 meses.
# MAGIC
# MAGIC **Chamadas feitas:** 3 (primeira página, última página e o detalhe de uma votação).
# MAGIC
# MAGIC **Fonte:** Dados Abertos da Câmara dos Deputados, API v2.

# COMMAND ----------

dbutils.widgets.text("ano", "2025", "Ano da fatia")
ANO = dbutils.widgets.get("ano").strip()
if not (ANO.isdigit() and len(ANO) == 4):
    raise ValueError(f"Parâmetro 'ano' inválido: {ANO!r}. Use quatro dígitos, por exemplo 2025.")
print(f"Fatia sondada: ano {ANO}")

# COMMAND ----------

import json
import math
import re
import time
from collections import Counter

import requests

BASE = "https://dadosabertos.camara.leg.br/api/v2"
HEADERS = {"Accept": "application/json", "User-Agent": "lakehouse-camara-projeto-final/1.0"}
# A API aceita no máximo 3 meses entre dataInicio e dataFim (HTTP 400 acima disso).
# A sondagem usa o primeiro trimestre; a extração completa percorre os 4 trimestres do ano.
PARAMS = {
    "dataInicio": f"{ANO}-01-01",
    "dataFim": f"{ANO}-12-31",
    "itens": 100,
    "ordem": "ASC",
    "ordenarPor": "dataHoraRegistro",
}
PLACAR = re.compile(r"Sim:\s*(\d+);\s*Não:\s*(\d+)")


def chamar(url, params=None):
    """GET simples, com tempo medido. Em falha de rede, explica o provável motivo."""
    inicio = time.time()
    try:
        resposta = requests.get(url, params=params, headers=HEADERS, timeout=60)
    except requests.exceptions.RequestException as erro:
        raise RuntimeError(
            f"Falha de rede ao chamar {url}: {erro}\n"
            "Se a mensagem indicar bloqueio de DNS ou de conexão, o Free Edition pode não "
            "alcançar este domínio: copie a mensagem completa e traga na aula de dúvidas."
        ) from erro
    return resposta, time.time() - inicio


# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Primeira página: conectividade, total informado e paginação

# COMMAND ----------

# A API limita o intervalo dataInicio/dataFim a no máximo 3 meses (HTTP 400 acima disso):
# a sondagem usa o primeiro trimestre do ano.
resposta, segundos = chamar(f"{BASE}/votacoes", {**PARAMS, "dataFim": f"{ANO}-03-31"})
print("URL chamada     :", resposta.url)
print("HTTP            :", resposta.status_code)
print("Content-Type    :", resposta.headers.get("Content-Type"))
print("X-Total-Count   :", resposta.headers.get("X-Total-Count"))
print("Cache-Control   :", resposta.headers.get("Cache-Control"))
print("Retry-After     :", resposta.headers.get("Retry-After"))
print(f"Tempo da chamada: {segundos:.2f} s")

if resposta.status_code != 200:
    raise RuntimeError(f"HTTP {resposta.status_code}: {resposta.text[:300]}")

corpo = resposta.json()
pagina1 = corpo["dados"]
links = {l["rel"]: l["href"] for l in corpo.get("links", [])}
total_api = int(resposta.headers.get("X-Total-Count") or 0)

print("Itens nesta página:", len(pagina1))
print("Links de paginação:", {rel: href for rel, href in links.items() if rel in ("next", "last", "self")})
if total_api:
    print("Páginas de 100 necessárias:", math.ceil(total_api / 100))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Estrutura do registro (campos e exemplos)

# COMMAND ----------

primeiro = pagina1[0]
print("Campos do registro:")
for campo, valor in primeiro.items():
    print(f"  {campo:<28} {type(valor).__name__:<8} exemplo: {str(valor)[:70]!r}")

print("\nDois registros completos:")
print(json.dumps(pagina1[:2], ensure_ascii=False, indent=2))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Última página: confere a ordenação e o fim da série

# COMMAND ----------

ultima = []
if "last" in links:
    resp_ultima, _ = chamar(links["last"])
    resp_ultima.raise_for_status()
    ultima = resp_ultima.json()["dados"]
    print("Itens na última página:", len(ultima))
    print("Primeiro da última página:", ultima[0].get("id"), ultima[0].get("dataHoraRegistro"))
    print("Último da última página  :", ultima[-1].get("id"), ultima[-1].get("dataHoraRegistro"))
else:
    print("A API não devolveu o link 'last'; só há uma página.")

print("Primeiro da primeira página:", pagina1[0].get("id"), pagina1[0].get("dataHoraRegistro"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Perfil das amostras (primeira + última página)

# COMMAND ----------

amostra = pagina1 + ultima
print(f"Registros na amostra: {len(amostra)}")

print("\nNulos e vazios por campo:")
for campo in primeiro.keys():
    vazios = sum(1 for r in amostra if r.get(campo) in (None, "", []))
    print(f"  {campo:<28} {vazios:>4} de {len(amostra)}")

ids = [r.get("id") for r in amostra]
print(f"\nid: {len(ids)} valores, {len(set(ids))} distintos, exemplo de formato: {ids[0]!r}")

if "aprovacao" in primeiro:
    print("Valores de 'aprovacao':", dict(Counter(r.get("aprovacao") for r in amostra)))
if "siglaOrgao" in primeiro:
    print("Órgãos mais frequentes:", Counter(r.get("siglaOrgao") for r in amostra).most_common(8))

for campo in ("data", "dataHoraRegistro"):
    if campo in primeiro:
        valores = sorted(str(r[campo]) for r in amostra if r.get(campo))
        print(f"{campo}: mínimo {valores[0]!r}, máximo {valores[-1]!r}")

if "descricao" in primeiro:
    com_placar = sum(1 for r in amostra if PLACAR.search(r.get("descricao") or ""))
    print(f"'descricao' com placar 'Sim: N; Não: N': {com_placar} de {len(amostra)}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Detalhe de uma votação (existe um campo de última atualização?)

# COMMAND ----------

resp_detalhe, _ = chamar(f"{BASE}/votacoes/{primeiro['id']}")
print("HTTP detalhe:", resp_detalhe.status_code)
resp_detalhe.raise_for_status()
detalhe = resp_detalhe.json()["dados"]
print("Campos do detalhe:", list(detalhe.keys()))
candidatos = [c for c in detalhe if re.search(r"data|hora|atualiz|modific", c, re.I)]
print("Campos que parecem data/hora:", {c: detalhe[c] for c in candidatos})

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Resumo para copiar e colar de volta na conversa

# COMMAND ----------

resumo = {
    "ano": ANO,
    "http": resposta.status_code,
    "x_total_count": total_api,
    "paginas_de_100": math.ceil(total_api / 100) if total_api else None,
    "campos_da_lista": list(primeiro.keys()),
    "campos_do_detalhe": list(detalhe.keys()),
    "campos_data_hora_no_detalhe": candidatos,
    "tempo_primeira_chamada_s": round(segundos, 2),
    "ids_distintos_na_amostra": f"{len(set(ids))}/{len(ids)}",
    "aprovacao": dict(Counter(r.get("aprovacao") for r in amostra)) if "aprovacao" in primeiro else None,
    "descricao_com_placar_na_amostra": (
        f"{sum(1 for r in amostra if PLACAR.search(r.get('descricao') or ''))}/{len(amostra)}"
        if "descricao" in primeiro else None
    ),
}
print(json.dumps(resumo, ensure_ascii=False, indent=2))
