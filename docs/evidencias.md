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

## Pendentes

- Perfil da Bronze (consultas 1 a 4) e `printSchema`.
- Silver: escopo, MERGE, segundo MERGE com 0 linhas, regras de qualidade.
- Gold: reconciliações.
- Job: print do run com todas as tasks verdes.
