# Evidências de execução

Somente saídas reais copiadas do Databricks. Nada aqui foi estimado.

## Landing → API (requisito 2), ano 2025

- Extração de referência (`_manifesto.json`): 2026-12-08T21:43:24+00:00
- O manifesto só é gravado depois que a conferência da Landing passa (linhas gravadas = `X-Total-Count`
  da API em cada trimestre, páginas esperadas = páginas gravadas, datas dentro da janela, ids sem repetição).
- Total do ano na Landing: **13.635** votações em **138** páginas (valor confirmado pela Bronze, abaixo).
- Tabela de conferência por trimestre: _a colar (saída da célula "Conferência da Landing contra a API")_.

## Bronze → Landing → API (requisito 3), ano 2025

```
ids distintos na Bronze: 13635 (a unicidade da chave é tratada na Silver)

OK   linhas Bronze = linhas gravadas na Landing: 13635 x 13635
OK   linhas Bronze = total informado pela API: 13635 x 13635
OK   arquivos lidos = páginas gravadas na Landing: 138 x 138

Conferência da Bronze: OK
```

Votações por mês, Bronze 2025 (consulta 5 do perfil):

| mês | votações |
|---|---|
| 2025-02 | 117 |
| 2025-03 | 342 |
| 2025-04 | 1066 |
| 2025-05 | 1488 |
| 2025-06 | 668 |
| 2025-07 | 1700 |
| 2025-08 | 1828 |
| 2025-09 | 1549 |
| 2025-10 | 1878 |
| 2025-11 | 1414 |
| 2025-12 | 1585 |

Consistência com a sondagem: fevereiro + março = 117 + 342 = 459, igual ao `X-Total-Count` do 1º trimestre
(janeiro não tem votações).

## Perfil da Bronze 2025 (base das regras de qualidade)

Nulos e chave (consulta 1):

| linhas | ids distintos | id nulo | data nula | dataHoraRegistro nula | siglaOrgao nula | descrição vazia | aprovacao nula | proposicaoObjeto nula |
|---|---|---|---|---|---|---|---|---|
| 13635 | 13635 | 0 | 0 | 64 | 0 | 0 | 107 | 8486 |

`aprovacao`: 1 = 12954, 0 = 574, nula = 107.

Órgãos: 63 siglas distintas. Maiores: PLEN 2008, CCJC 1578, CPD 1204, CCOM 927, CSPCCO 772.

Datas (consultas 3): `data` com 10 caracteres, de 2025-02-04 a 2025-12-23; `dataHoraRegistro` com 19 caracteres,
de 2025-02-04T17:09:33 a 2026-07-01T15:14:21. Datas inválidas: 0 e 0. Data diferente do dia do registro: 484.
Registro no futuro: 0. Fora de 2025: 0.

Consulta 4 (placar na descrição) e `printSchema`: _a colar_.

## Silver (requisitos 4, 5 e 6), ano 2025

Regras que falham o Job (seção 4, última consulta):

| regra | verificação |
|---|---|
| R1 | OK |
| R3 | OK |

Decisão de escopo (seção 5):

| recebidas_na_bronze | validas_para_a_silver | descartadas | mantidas_com_marca |
|---|---|---|---|
| 13635 | 13635 | 0 | 64 |

MERGE da primeira execução (seção 6):

| num_affected_rows | num_updated_rows | num_deleted_rows | num_inserted_rows |
|---|---|---|---|
| 13635 | 0 | 0 | 13635 |

**Segundo MERGE, mesmos dados (seção 7): zero linhas modificadas.**

| num_affected_rows | num_updated_rows | num_deleted_rows | num_inserted_rows |
|---|---|---|---|
| 0 | 0 | 0 | 0 |

Consistência com o perfil: 64 linhas mantidas com marca = 64 votações sem `dataHoraRegistro` (R4).

Ainda a colar: tabela de contagem de violações por regra (seção 4, consulta anterior) e a conferência da seção 8.

### Regras de qualidade, contagem registrada em `silver.qualidade_votacoes` (requisito 6)

| regra | descrição | violações | tratamento |
|---|---|---|---|
| R1 | id não nulo | 0 | Falha o Job |
| R2 | id sem repetição | 0 | Mantém a versão mais recente e descarta as outras |
| R3 | data existe e está no ano da fatia | 0 | Falha o Job |
| R4 | dataHoraRegistro preenchido (é a versão) | 64 | Mantém com marca R4; versão = data da votação às 00:00 |
| R5 | dataHoraRegistro não está no futuro | 0 | Mantém com marca R5 |
| R6 | aprovacao é 0, 1 ou nula | 0 | Vira nulo com marca R6 |

Coerência: as 64 violações da R4 são as 64 linhas "mantidas com marca" da decisão de escopo.

## Gold (requisito 7)

### gold.votacoes_dia_semana (04b), completa

INSERT: 10 linhas inseridas (4 dias do Plenário + 6 de Demais órgãos).

Reconciliação contra a Silver (soma dos valores):

| métrica | gold | silver | conferência |
|---|---|---|---|
| votações | 13635 | 13635 | OK |
| aprovadas | 12954 | 12954 | OK |
| rejeitadas | 574 | 574 | OK |
| sem resultado | 107 | 107 | OK |
| votações do Plenário | 2008 | 2008 | OK |

Coerência interna:

| grupo_orgao | soma_pct | linhas_incoerentes | conferência |
|---|---|---|---|
| Demais órgãos | 100 | 0 | OK |
| Plenário | 99.99 | 0 | OK |

Tabela:

| dia_semana_num | dia_semana | grupo_orgao | votações | aprovadas | rejeitadas | sem_resultado | taxa_aprovacao_pct | pct_das_votacoes_do_grupo |
|---|---|---|---|---|---|---|---|---|
| 1 | Segunda-feira | Plenário | 228 | 181 | 35 | 12 | 83.8 | 11.35 |
| 2 | Terça-feira | Plenário | 633 | 513 | 72 | 48 | 87.69 | 31.52 |
| 3 | Quarta-feira | Plenário | 802 | 663 | 95 | 44 | 87.47 | 39.94 |
| 4 | Quinta-feira | Plenário | 345 | 315 | 27 | 3 | 92.11 | 17.18 |
| 1 | Segunda-feira | Demais órgãos | 116 | 98 | 18 | 0 | 84.48 | 1 |
| 2 | Terça-feira | Demais órgãos | 4265 | 4183 | 82 | 0 | 98.08 | 36.68 |
| 3 | Quarta-feira | Demais órgãos | 6798 | 6560 | 238 | 0 | 96.5 | 58.47 |
| 4 | Quinta-feira | Demais órgãos | 426 | 423 | 3 | 0 | 99.3 | 3.66 |
| 5 | Sexta-feira | Demais órgãos | 19 | 15 | 4 | 0 | 78.95 | 0.16 |
| 6 | Sábado | Demais órgãos | 3 | 3 | 0 | 0 | 100 | 0.03 |

Conferência manual das somas: Plenário 228+633+802+345 = 2008; Demais órgãos 116+4265+6798+426+19+3 = 11627;
2008 + 11627 = 13635, o total da Silver.

### gold.votacoes_orgao_mes (04a), parcial

Coerência interna: `linhas_incoerentes = 0`, conferência OK.

Os 10 órgãos com mais votações (consulta de amostra):

| sigla_orgao | votações | aprovadas | rejeitadas | sem_resultado | taxa_aprovacao_pct |
|---|---|---|---|---|---|
| PLEN | 2008 | 1672 | 229 | 107 | 87.95 |
| CCJC | 1578 | 1528 | 50 | 0 | 96.83 |
| CPD | 1204 | 1199 | 5 | 0 | 99.58 |
| CCOM | 927 | 912 | 15 | 0 | 98.38 |
| CSPCCO | 772 | 749 | 23 | 0 | 97.02 |
| CSAUDE | 599 | 553 | 46 | 0 | 92.32 |
| CAPADR | 502 | 493 | 9 | 0 | 98.21 |
| CE | 448 | 421 | 27 | 0 | 93.97 |
| CCP | 346 | 346 | 0 | 0 | 100 |
| CMADS | 287 | 216 | 71 | 0 | 75.26 |

As contagens por órgão coincidem com as do perfil da Bronze (PLEN 2008, CCJC 1578, CPD 1204 etc.).
Nos 107 sem resultado, todos estão no PLEN (1672 + 229 + 107 = 2008).

**Ainda a colar:** a tabela de reconciliação da 04a (4 linhas) e a saída do INSERT desta tabela.
Observação: o bloco rotulado "Mes" na colagem anterior tinha as colunas de um MERGE (updated/deleted) com zeros,
formato que o INSERT da 04a não produz; deve ter vindo de outra célula.

### O que os números mostram (para o README)

- O Plenário concentra 2.008 votações (14,73% das 13.635) e tem taxa de aprovação de 87,95%, menor que a de
  CCJC, CPD, CCOM e CSPCCO. Das 107 votações sem resultado, todas são do Plenário.
- As votações se concentram na terça e na quarta: 71,46% das do Plenário e 95,15% das dos demais órgãos.
  O Plenário não vota de sexta a domingo; os demais órgãos têm 19 votações na sexta e 3 no sábado.
- Entre os 10 órgãos com mais votações, a CMADS tem a menor taxa de aprovação (75,26%) e a CCP aprova todas (100%).
- Os números descrevem o que foi registrado; a análise não investiga as causas das diferenças.

## Validação final (05_validacao_final.sql), execução de 2026-12-09

| checagem | esperado | obtido | status |
|---|---|---|---|
| C1 Bronze = Silver (linhas do ano) | 13635 | 13635 | OK |
| C2 Bronze sem linha sem arquivo de origem | 0 | 0 | OK |
| C3 Silver: ids repetidos | 0 | 0 | OK |
| C4 Silver: nulos em id, data, versão, órgão ou resultado | 0 | 0 | OK |
| C5 Silver: votação com data no futuro | 0 | 0 | OK |
| C6 Gold órgão/mês: soma de votações = Silver | 13635 | 13635 | OK |
| C7 Gold dia da semana: soma de votações = Silver | 13635 | 13635 | OK |
| C8 Gold órgão/mês: soma de aprovadas = Silver | 12954 | 12954 | OK |
| C9 Gold dia da semana: soma de aprovadas = Silver | 12954 | 12954 | OK |
| C10 Tabelas sem comentário em silver e gold | 0 | 0 | OK |
| C11 Colunas sem comentário em silver e gold | 0 | 0 | OK |

Idempotência pelo histórico Delta da Silver (`DESCRIBE HISTORY`):

```
versão 2 | 2026-12-09 12:21:29 | inseridas=0     atualizadas=0 removidas=0 linhas_origem=13635
versão 1 | 2026-12-09 12:21:23 | inseridas=13635 atualizadas=0 removidas=0 linhas_origem=13635
Idempotência: OK (o último MERGE inseriu 0 e atualizou 0 linhas)
```

Linhas por camada: Bronze 13635, Silver 13635, `gold.votacoes_orgao_mes` 382, `gold.votacoes_dia_semana` 10.

As checagens C6 a C9 reconciliam também a `gold.votacoes_orgao_mes` contra a Silver (votações e aprovadas),
o que cobre a tabela de reconciliação da 04a que faltava colar.

## Job e Asset Bundle (requisito 9), 2026-12-09

Deploy pelo workspace (target `dev`); endereço do workspace e id do deployment omitidos:

```
[09/12/2026, 19:15:21] Running "deploy" on "dev" target
Source-linked deployment is enabled. Deployed resources reference the source files in your working tree instead of separate copies.
Created jobs.pipeline_votacoes
Files: 0 uploaded, 0 deleted
Resources: 1 created, 0 changed, 0 deleted, 0 unchanged
[09/12/2026, 19:15:23] Finished "deploy" on "dev" target successfully
```

Execução do Job `pipeline_votacoes_camara`, `ano = 2025`: **Succeeded**, duração 9 min 2 s.

Ainda a anexar: captura do run com as 6 tasks (`docs/run_job.png`).

## Pendentes

- `printSchema` da Bronze e consulta 4 do perfil (placar).
- Conferência da seção 8 do `03_silver.sql` (opcional: o `05_validacao_final` já cobre Bronze = Silver).
- Captura do run do Job (imagem em `docs/run_job.png`).
