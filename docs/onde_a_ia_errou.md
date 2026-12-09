# Onde a IA errou

Registro cronológico dos erros da IA durante o projeto, com a causa e a correção.
Cada linha alimenta a seção correspondente do README.

| # | Etapa | O que a IA afirmou ou fez | O que era verdade | Como foi percebido | Correção |
|---|---|---|---|---|---|
| 1 | Sondagem da API | Apresentou como conhecido que `dataInicio` e `dataFim` só precisam estar no mesmo ano civil, e montou a consulta com o ano inteiro. | A API limita o intervalo a no máximo 3 meses e responde HTTP 400 acima disso. | A primeira execução da sondagem falhou. | A sondagem usa o 1º trimestre. A extração percorre 4 janelas trimestrais por ano. |
| 2 | Planejamento | Estimou "cerca de 2 mil votações por ano", extrapolando o 1º trimestre da sondagem (459 votações). | O ano de 2025 tem 13.635 votações. O 1º trimestre é o mais fraco do ano (janeiro é recesso e não tem votação). | A conferência da Bronze mostrou 13.635 linhas. | O volume continua compatível com o Free Edition (138 páginas de 100 itens), mas a estimativa não vale: o README usa o número medido. |
| 3 | Planejamento da Gold | Planejou a Gold 2 como "dia da semana e turno", assumindo que a hora de `dataHoraRegistro` fosse a hora da votação. | Em 484 votações o registro ocorreu em outro dia que não o da votação, e 64 não têm registro. A hora do registro não é a hora da votação. | O perfil da Bronze (consulta de datas) antes de escrever a Silver. | A Gold 2 passou a ser por dia da semana e grupo de órgão, usando só `data`, que é completa e válida. |

**Causa raiz do erro 1:** a IA se apoiou em notas de terceiros que só testaram intervalos curtos e tratou
a regra como fato, sem confirmar na própria API. Prática adotada desde então: todo limite da API é
hipótese até a sondagem real confirmar.

**Causa raiz do erro 2:** a IA extrapolou um trimestre para o ano sem checar a sazonalidade. Prática adotada:
estimativas de volume só valem depois de medidas na própria extração.

**Causa raiz do erro 3:** a IA planejou uma análise sobre um campo sem ter olhado o dado. Prática adotada: o
perfil da Bronze vem antes de definir contrato, regras e tabelas Gold (feito, e foi ele que evitou a falha).
