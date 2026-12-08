# Onde a IA errou

Registro cronológico dos erros da IA durante o projeto, com a causa e a correção.
Cada linha alimenta a seção correspondente do README.

| # | Etapa | O que a IA afirmou ou fez | O que era verdade | Como foi percebido | Correção |
|---|---|---|---|---|---|
| 1 | Sondagem da API | Apresentou como conhecido que `dataInicio` e `dataFim` só precisam estar no mesmo ano civil, e montou a consulta com o ano inteiro. | A API limita o intervalo a no máximo 3 meses e responde HTTP 400 acima disso. | A primeira execução da sondagem falhou. | A sondagem usa o 1º trimestre. A extração percorre 4 janelas trimestrais por ano. |

**Causa raiz do erro 1:** a IA se apoiou em notas de terceiros que só testaram intervalos curtos e tratou
a regra como fato, sem confirmar na própria API. Prática adotada desde então: todo limite da API é
hipótese até a sondagem real confirmar.
