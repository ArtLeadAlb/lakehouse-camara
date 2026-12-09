# Lakehouse das votações da Câmara dos Deputados

Pipeline de engenharia de dados no **Databricks Free Edition** que extrai as votações da Câmara dos Deputados
de uma API pública, passa pelas camadas Landing, Bronze, Silver e Gold (arquitetura Medallion) e entrega
duas tabelas analíticas, com qualidade medida, MERGE idempotente e execução automatizada por Job
(Databricks Asset Bundle).

- **Stack:** Python, PySpark, Spark SQL, Delta Lake, Unity Catalog, Databricks Jobs e Asset Bundles.
- **Dados de exemplo executados:** ano de 2025, com 13.635 votações.

## 1. Problema e pergunta de negócio

A Câmara decide a pauta legislativa em votações espalhadas por Plenário, comissões permanentes, comissões
especiais e outros órgãos. Quem acompanha o Legislativo precisa saber **onde** essas votações acontecem,
**quando** e **com que resultado**.

**Pergunta principal:** como a Câmara decide em um ano? Em quais órgãos as votações acontecem, qual a taxa de
aprovação de cada um e em que dias da semana elas se concentram?

| Tabela Gold | Parte da pergunta que responde |
|---|---|
| `gold.votacoes_orgao_mes` | Em quais órgãos, com que volume por mês e com que taxa de aprovação? |
| `gold.votacoes_dia_semana` | Em que dias da semana se vota, e o Plenário se comporta diferente dos demais órgãos? |

## 2. API utilizada

- **Dados Abertos da Câmara dos Deputados, API v2**, endpoint `GET /votacoes`, sem chave de autenticação.
- Documentação: <https://dadosabertos.camara.leg.br/swagger/api.html>
- Formato: JSON `{"dados": [...], "links": [...]}`, 100 itens por página no máximo, total no cabeçalho
  `X-Total-Count`, paginação pelo link `next`.

**Por que esta API** (alternativas avaliadas na Fase 1):

| Opção | Motivo de não escolher |
|---|---|
| Open-Meteo | Sem identificador nem versão do registro; a chave teria de ser inventada. |
| SGS do Banco Central | Idem, e somar taxas (Selic, IPCA) não tem sentido analítico. |
| Câmara, proposições | Boa versão (`statusProposicao.dataHora`), mas exige uma chamada de detalhe por proposição (milhares). |
| **Câmara, votações** | Poucas chamadas, total informado, id estável, fatia natural por data. |

**Descobertas da sondagem** (`notebooks/00_sondagem_api.py`): a API aceita **no máximo 3 meses** entre
`dataInicio` e `dataFim` (HTTP 400 acima disso), então cada ano é extraído em 4 janelas trimestrais.

## 3. Arquitetura

```mermaid
flowchart LR
    API["API Câmara<br/>/votacoes"] -->|"01 · extração (4 janelas trimestrais)"| L["Landing<br/>Volume landing (JSON)"]
    L -->|"02 · Bronze parametrizada por ano"| B["Bronze<br/>bronze.votacoes_ANO"]
    B -->|"03 · tipagem, qualidade, MERGE"| S["Silver<br/>silver.votacoes"]
    S --> G1["Gold<br/>votacoes_orgao_mes"]
    S --> G2["Gold<br/>votacoes_dia_semana"]
    G1 --> V["05 · validação final"]
    G2 --> V
```

### Unity Catalog

```
lakehouse_camara                       (catálogo)
├── bronze                             (schema)  bronze.votacoes_<ano>
│   └── landing                        (volume)  /Volumes/lakehouse_camara/bronze/landing/
├── silver                             (schema)  silver.votacoes, silver.qualidade_votacoes
└── gold                               (schema)  gold.votacoes_orgao_mes, gold.votacoes_dia_semana
```

O volume `landing` fica dentro do schema `bronze` para manter os três schemas do requisito.
Criação: `sql/00_setup_unity_catalog.sql`.

## 4. Camadas e grão de cada tabela

| Objeto | Grão (o que é uma linha) | Chave |
|---|---|---|
| Landing: `votacoes/ano=AAAA/trimestre=T/pagina_NNN.json` | Uma página da API (até 100 votações), bytes originais | nome do arquivo |
| `bronze.votacoes_<ano>` | Uma votação como veio da API, mais metadados de ingestão | `id` (sem unicidade garantida) |
| `silver.votacoes` | **Uma votação** | `id` |
| `silver.qualidade_votacoes` | Uma regra de qualidade em uma execução | (`ano_fatia`, `regra`, `executado_em`) |
| `gold.votacoes_orgao_mes` | **Um órgão em um mês** | (`sigla_orgao`, `ano`, `mes`) |
| `gold.votacoes_dia_semana` | **Um dia da semana em um grupo de órgão** (Plenário ou Demais órgãos) | (`dia_semana_num`, `grupo_orgao`) |

### Landing (`01_extracao_landing.py`)
- Percorre as 4 janelas trimestrais do ano seguindo o link `next`, com nova tentativa em erro de rede, 429 e 5xx.
- Grava cada página sem alterar os bytes. Registra a extração em `_manifesto.json`.
- **Conferência:** por janela, linhas gravadas = `X-Total-Count`; páginas gravadas = esperadas; datas dentro da
  janela; ids sem repetição no ano. Divergência interrompe o notebook.
- A pasta do ano é refeita a cada execução (reprocessamento limpo).

### Bronze (`02_bronze.py`)
- **Um único notebook**, widget `ano`. Dele saem o caminho da Landing e a tabela de destino
  (`bronze.votacoes_<ano>`); ninguém escolhe caminho ou tabela.
- Campos da API como vieram, mais `_arquivo_origem`, `_ingerido_em`, `_ano_fatia`, `_origem`.
- `overwrite` por ano, então é reprocessável.
- **Conferência:** linhas = linhas da Landing = total da API; arquivos lidos = páginas gravadas.

### Silver (`03_silver.sql`)
Contrato com schema explícito e `COMMENT` em cada coluna (ver `DESCRIBE TABLE lakehouse_camara.silver.votacoes`).
Principais colunas: `id`, `data_votacao` (DATE), `data_hora_registro` (TIMESTAMP), `versao`, `sigla_orgao`,
`aprovacao` (1, 0 ou nula), `resultado` (Aprovada, Rejeitada, Sem resultado), `alerta_qualidade`,
`registro_no_dia_da_votacao` e colunas de rastreabilidade (`ano_fatia`, `arquivo_origem`, `ingerido_em`).

### Gold (`04a_...sql` e `04b_...sql`)
Ambas com `CREATE OR REPLACE TABLE`, schema explícito, comentários em tabela e colunas, sem parâmetro (recalculam
sobre a Silver inteira) e com reconciliação de **somas** contra a Silver.

**`gold.votacoes_orgao_mes`**: `sigla_orgao`, `ano`, `mes`, `mes_referencia`, `votacoes`, `aprovadas`,
`rejeitadas`, `sem_resultado`, `taxa_aprovacao_pct`.

**`gold.votacoes_dia_semana`**: `dia_semana_num` (1 = segunda ... 7 = domingo), `dia_semana`, `grupo_orgao`,
`votacoes`, `aprovadas`, `rejeitadas`, `sem_resultado`, `taxa_aprovacao_pct`, `pct_das_votacoes_do_grupo`.

`taxa_aprovacao_pct` = aprovadas / (aprovadas + rejeitadas) x 100. As votações **sem resultado ficam fora do
denominador**, porque a API não informa o desfecho delas; a taxa fica nula, não zero, quando não houve resultado.

Os indicadores estão em arquivos `.sql` próprios (um por tabela); nenhum indicador é calculado em Python.

## 5. Chave, versão e idempotência

- **Chave:** `id` da votação (texto, por exemplo `2332174-59`). Em 2025: 13.635 linhas, 13.635 ids distintos.
- **Versão:** `dataHoraRegistro`. A API **não** tem um campo "atualizado em", nem na lista nem no detalhe;
  esta é uma escolha documentada. No perfil, o campo chega a 2026-07-01 para votações de 2025, ou seja, recebe
  valores depois da votação, o que é compatível com acompanhar atualizações. **Isso não prova** que a API o altera
  quando uma votação é corrigida.
- **Versão ausente:** 64 votações vêm sem `dataHoraRegistro`. A versão delas é a data da votação às 00:00, para
  o MERGE nunca comparar com nulo. Um registro com `dataHoraRegistro` é sempre mais novo que o mesmo sem ele.
- **MERGE** (`03_silver.sql`): insere ids novos e só atualiza quando `versao` recebida > `versao` armazenada.
- **Prova de idempotência:** o notebook roda o mesmo MERGE duas vezes seguidas, e a validação final lê o histórico
  Delta. Resultado real (`DESCRIBE HISTORY`):

```
versão 2 | inseridas=0     atualizadas=0 removidas=0 linhas_origem=13635
versão 1 | inseridas=13635 atualizadas=0 removidas=0 linhas_origem=13635
```

## 6. Decisão de escopo da Silver

| Recebidas na Bronze | Válidas para a Silver | Descartadas | Mantidas com marca |
|---|---|---|---|
| 13.635 | 13.635 | 0 | 64 |

Entra toda linha com `id`; repetidas pelo mesmo id contam uma vez (versão mais recente). Nada é descartado por
campo nulo, porque isso tiraria votações reais das análises. Os estados ficam explícitos: `aprovacao` nula (107)
vira `Sem resultado` (e não 0, que inventaria uma rejeição) e `dataHoraRegistro` nulo (64) recebe a marca
`R4_registro_ausente`.

## 7. Regras de Data Quality

Escritas depois do perfil da Bronze (`sql/01_perfil_bronze.sql`), não antes. Cada execução grava as contagens em
`silver.qualidade_votacoes`.

| Regra | O que verifica | Violações medidas na execução (2025) | Tratamento e justificativa |
|---|---|---|---|
| R1 | `id` não nulo | 0 | **Falha o Job.** A chave é o contrato com a API; id vazio indica mudança de formato. |
| R2 | `id` sem repetição | 0 | **Mantém a versão mais recente.** Repetição é esperada ao reextrair. |
| R3 | `data` existe e está no ano da fatia | 0 | **Falha o Job.** Data fora do ano indica falha na janela (a API já erra intervalos que cruzam anos). |
| R4 | `dataHoraRegistro` preenchido (é a versão) | **64** | **Mantém com marca**; a versão usa a data da votação. |
| R5 | `dataHoraRegistro` não está no futuro | 0 | **Mantém com marca.** |
| R6 | `aprovacao` é 0, 1 ou nula | 0 | Valor fora do domínio **vira nulo com marca.** |

As contagens acima são as registradas por `03_silver.sql` em `silver.qualidade_votacoes` e coincidem com as do
perfil da Bronze (`sql/01_perfil_bronze.sql`). A única regra com violações é a R4: 64 votações sem
`dataHoraRegistro`, mantidas com marca. R1 e R3, que falhariam o Job, passaram. A tabela completa está em
`docs/evidencias.md`.

## 8. Resultados

Execução de 2025 (valores reais, ver `docs/evidencias.md`):

- **O Plenário concentra 2.008 das 13.635 votações (14,73%)** e aprova 87,95% das votações com resultado, menos
  que CCJC (96,83%), CPD (99,58%), CCOM (98,38%) e CSPCCO (97,02%). Todas as 107 votações sem resultado são do Plenário.
- **As votações se concentram na terça e na quarta:** 71,46% das do Plenário e 95,15% das dos demais órgãos.
  O Plenário não vota de sexta a domingo; os demais órgãos têm 19 votações na sexta e 3 no sábado.
- Entre os 10 órgãos com mais votações, a **CMADS tem a menor taxa de aprovação (75,26%)**; a CCP aprova todas (100%).
- Abril a dezembro de 2025 têm entre 668 e 1.878 votações por mês; fevereiro tem 117 e março 342 (janeiro é recesso e não tem votação).

Os números descrevem o que foi registrado; a análise não investiga as causas das diferenças.

## 9. Reconciliações e validação

- **Landing:** 13.635 votações em 138 páginas = total informado pela API.
- **Bronze:** linhas = Landing = API (13.635) e arquivos lidos = páginas gravadas (138).
- **Silver:** 13.635 = linhas válidas da Bronze.
- **Gold:** somas de votações (13.635), aprovadas (12.954), rejeitadas (574) e sem resultado (107) batem com a Silver;
  total do Plenário (2.008) também.
- **Validação final** (`05_validacao_final.sql`): 11 checagens `OK`, entre elas nenhuma tabela ou coluna sem
  comentário em `silver` e `gold`, e a idempotência lida do histórico Delta.

## 10. Estrutura do repositório

```
lakehouse-camara/
├── databricks.yml                         bundle e Job
├── README.md
├── notebooks/
│   ├── 00_sondagem_api.py                 olhar a API antes de construir (não grava nada)
│   ├── 01_extracao_landing.py             API -> Volume
│   ├── 02_bronze.py                       Bronze única, widget ano
│   ├── 03_silver.sql                      contrato, qualidade, MERGE
│   ├── 04a_gold_votacoes_orgao_mes.sql
│   ├── 04b_gold_votacoes_dia_semana.sql
│   └── 05_validacao_final.sql
├── sql/
│   ├── 00_setup_unity_catalog.sql         catálogo, schemas, volume
│   └── 01_perfil_bronze.sql               perfil que originou as regras de qualidade
└── docs/
    ├── decisoes.md                        decisões técnicas com a evidência de cada uma
    ├── evidencias.md                      saídas reais das execuções
    └── onde_a_ia_errou.md                 registro dos erros da IA
```

Uma observação sobre linguagens: a extração e a Bronze são Python (ingestão); Silver, Gold e validação são SQL.
Há duas células Python em notebooks SQL (`03` e `05`) só para ligar o widget `ano` ao nome da tabela Bronze,
e nenhuma contém indicador.

## 11. Job e Databricks Asset Bundle

`databricks.yml` define o Job `pipeline_votacoes_camara` no target `dev` (`mode: development`), com o parâmetro
`ano` (padrão `"2025"`) repassado a cada task por `{{job.parameters.ano}}`. Nenhuma task declara cluster:
tudo roda em compute serverless, o que o Free Edition oferece.

```
extracao_landing -> bronze -> silver -> gold_votacoes_orgao_mes  \
                                     -> gold_votacoes_dia_semana -> validacao_final
```

As dependências usam `depends_on`. As duas Golds rodam em paralelo; a validação final espera as duas.

O deploy foi feito pelo workspace com **source-linked deployment**: em vez de copiar os arquivos, o Job aponta para
os notebooks do próprio Git folder (por isso o deploy informa `0 uploaded`). Consequência: o Job executa a versão
que estiver na branch carregada no Git folder naquele momento.

## 12. Como reproduzir

### Pré-requisitos
- Conta no **Databricks Free Edition** (compute serverless; nenhum cluster precisa ser criado).
- Conta no GitHub. O repositório é público, então clonar não exige credencial.
- Nenhuma chave de API: a API da Câmara é aberta.

### Passo 1. Criar o catálogo, os schemas e o volume
1. No Databricks, abra o **SQL Editor** (ou importe `sql/00_setup_unity_catalog.sql` como notebook).
2. Execute o arquivo inteiro. Ele pode ser rodado mais de uma vez (`IF NOT EXISTS`).
3. **Confira:** `SHOW SCHEMAS IN lakehouse_camara` deve listar `bronze`, `silver` e `gold`, e
   `SHOW VOLUMES IN lakehouse_camara.bronze` deve listar `landing`.

### Passo 2. Trazer o código para o Databricks
1. **Workspace > Create > Git folder**, cole a URL deste repositório e crie.
2. Confira que o `databricks.yml` aparece **na raiz** do Git folder (junto de `notebooks/`, `sql/` e `docs/`).
3. Se o repositório mudar depois, faça **Pull** no Git folder antes de executar: o Job usa os arquivos que estão
   nele (seção 11).

### Passo 3. Executar o pipeline completo pelo Job (recomendado)
1. Abra o `databricks.yml` e clique no ícone **Deployments**.
2. Escolha o target `dev` e clique em **Deploy**. Uma janela mostra a **validação** do bundle; confirme em **Deploy**.
3. O andamento aparece em *Project output*. Ao terminar com sucesso, o Job `pipeline_votacoes_camara` aparece
   em **Bundle resources**.
4. Clique no ícone de execução (play) ao lado do Job e acompanhe em **Jobs & Pipelines > Runs**.
5. **Duração observada:** cerca de 9 minutos para o ano de 2025. **Sucesso** = status `Succeeded` com as 6 tasks
   concluídas. A última, `validacao_final`, só termina se todas as checagens passarem.

O ano processado é o parâmetro `ano` do Job, com padrão `2025`, definido em `parameters` no `databricks.yml`.

**Alternativa pelo CLI** (se o ícone Deployments não aparecer no seu workspace). Na raiz do repositório clonado,
com o CLI já autenticado (confira com `databricks auth profiles`; se faltar, `databricks auth login --host <URL do workspace>`):

```bash
databricks bundle validate -t dev
databricks bundle deploy   -t dev
databricks bundle run pipeline_votacoes -t dev
```

### Passo 4. Executar notebook por notebook (alternativa, bom para depurar)
Abra cada notebook no Git folder e use **Run all**, **nesta ordem**. Nos que têm widget `ano`, deixe o valor desejado
(por exemplo `2025`) e use o **mesmo** valor em todos.

| Ordem | Notebook | Widget | O que esperar |
|---|---|---|---|
| 1 | `notebooks/01_extracao_landing.py` | `ano` | Tabela de conferência com 4 trimestres `OK`; arquivos no volume `landing`. |
| 2 | `notebooks/02_bronze.py` | `ano` | Três conferências `OK`; tabela `bronze.votacoes_<ano>`. |
| 3 | `notebooks/03_silver.sql` | `ano` | Tabela de regras de qualidade; primeiro MERGE insere as linhas; **segundo MERGE com 0 linhas**. |
| 4 | `notebooks/04a_gold_votacoes_orgao_mes.sql` | nenhum | Reconciliação com `OK`. |
| 5 | `notebooks/04b_gold_votacoes_dia_semana.sql` | nenhum | Reconciliação com `OK`. |
| 6 | `notebooks/05_validacao_final.sql` | `ano` | 11 checagens `OK` e "Idempotência: OK". |

Os notebooks `00_sondagem_api.py` e `sql/01_perfil_bronze.sql` são exploratórios (só leem) e não fazem parte do Job.

### Como verificar o resultado
- A saída da `05_validacao_final` (todas as linhas em `OK`) é o atestado do pipeline.
- Consulte as tabelas Gold:

```sql
SELECT * FROM lakehouse_camara.gold.votacoes_dia_semana ORDER BY grupo_orgao DESC, dia_semana_num;
SELECT * FROM lakehouse_camara.gold.votacoes_orgao_mes ORDER BY votacoes DESC LIMIT 20;
```

- Os valores esperados para 2025 (13.635 votações, 2.008 do Plenário) estão em `docs/evidencias.md`.

### Reprocessar e processar outro ano
- **Reprocessar o mesmo ano:** rode o Job ou os notebooks de novo. Landing e Bronze do ano são refeitas do zero; a
  Silver, por ser idempotente, **não altera nenhuma linha** se a API não trouxe versões mais novas; as Golds são recriadas.
- **Outro ano:** nos notebooks, troque o widget `ano` em `01`, `02`, `03` e `05` (as Golds recalculam sobre a Silver
  inteira, sem parâmetro). Pelo Job, altere o `default` do parâmetro `ano` no `databricks.yml`, faça o *Pull*
  e implante de novo. Cada ano cria sua própria tabela Bronze (`bronze.votacoes_<ano>`); a Silver acumula todos.

### Problemas comuns

| Mensagem ou sintoma | Causa e solução |
|---|---|
| `Não encontrei .../_manifesto.json` na Bronze | A extração do mesmo `ano` não rodou. Execute o `01` antes. |
| `A tabela ...bronze.votacoes_<ano> não existe` na Silver ou na validação | A Bronze do mesmo `ano` não rodou. Execute o `02` antes. |
| `Regra R1 violada` ou `Regra R3 violada` na Silver | A Landing trouxe id vazio ou data fora do ano. Reextraia (`01`) e confira o `_manifesto.json`. |
| `HTTP 400` na extração | A API aceita no máximo 3 meses por consulta. O notebook já divide o ano; só aparece se as janelas forem alteradas. |
| Erro de rede na extração | O workspace não alcançou `dadosabertos.camara.leg.br`. Tente de novo; o notebook repete 3 vezes antes de falhar. |
| `Reconciliação falhou` nas Golds ou `Validação falhou` no `05` | Rode a Silver de novo antes das Golds e confira a ordem do Passo 4. |
| Ícone **Deployments** ausente | O recurso de bundles no workspace está em Public Preview. Use a alternativa pelo CLI. |

### Limpeza (opcional)
Para apagar tudo que o projeto criou: `DROP CATALOG lakehouse_camara CASCADE;` (irreversível). O Job é removido
no próprio workspace, em **Jobs & Pipelines**.

## 13. Evidências do Job

Deploy do bundle pelo workspace (Git folder, target `dev`), em 09/12/2026. O endereço do workspace e o id do
deployment foram omitidos nesta cópia.

```
Running "deploy" on "dev" target
Source-linked deployment is enabled. Deployed resources reference the source files in your working tree instead of separate copies.
Created jobs.pipeline_votacoes
Files: 0 uploaded, 0 deleted
Resources: 1 created, 0 changed, 0 deleted, 0 unchanged
Finished "deploy" on "dev" target successfully
```

Execução do Job `pipeline_votacoes_camara` (parâmetro `ano = 2025`): **Succeeded, duração 9 min 2 s.**
Como cada task depende da anterior, um status geral de sucesso significa que as 6 tasks terminaram com sucesso;
a última, `validacao_final`, só conclui se as 11 checagens e a idempotência do MERGE passarem
(saída da validação na seção 9 e em `docs/evidencias.md`).

_Captura do run com o grafo das 6 tasks: `docs/run_job.png` (a adicionar)._

## 14. Onde a IA errou

Três erros da IA durante o projeto (detalhes em `docs/onde_a_ia_errou.md`):

| # | O que a IA afirmou ou fez | O que era verdade | Correção |
|---|---|---|---|
| 1 | Disse que a API só exigia datas no mesmo ano civil e montou a consulta com o ano inteiro. | A API limita o intervalo a 3 meses (HTTP 400). Descoberto na primeira execução da sondagem. | Extração em 4 janelas trimestrais. |
| 2 | Estimou cerca de 2 mil votações por ano, extrapolando o 1º trimestre. | 2025 tem 13.635; o 1º trimestre é o mais fraco do ano. Descoberto na conferência da Bronze. | O volume continua adequado ao Free Edition; o README usa o número medido. |
| 3 | Planejou a Gold 2 por "dia da semana e turno", assumindo que a hora do registro fosse a hora da votação. | Em 484 votações o registro ocorreu em outro dia; 64 não têm registro. Descoberto no perfil da Bronze. | Gold 2 por dia da semana e grupo de órgão, usando só a data. |

**Prática que evitou mais erros:** olhar o dado real (sondagem e perfil) antes de definir contrato, regras e
tabelas Gold.

## 15. Limitações conhecidas

- **Versão por convenção.** `dataHoraRegistro` não é um campo de atualização garantido pela API; se uma votação
  for corrigida sem mudar esse campo, o MERGE não a atualiza.
- **Hora da votação indisponível.** A hora do registro não equivale à da votação em 484 votações de 2025, por
  isso nenhuma análise usa horário.
- **Taxa de aprovação** ignora as votações sem resultado (107 em 2025), e a API não explica o motivo de a
  `aprovacao` vir nula.
- **Um ano executado.** O pipeline é parametrizado por `ano`, mas só 2025 foi processado e validado.
- **Sem testes unitários.** A qualidade é garantida dentro do pipeline (reconciliações e validação final), e a
  lógica fica em notebooks, não em módulos importáveis. A especificação deste projeto não exige testes unitários.
- **Placar** das votações nominais (`Sim: N; Não: N`) fica no texto da descrição e não foi extraído.
- Limites de compute e de concorrência do Free Edition não foram medidos.

## 16. Próximos passos

Processar outros anos; extrair o placar das votações nominais; publicar as Golds em um dashboard do Databricks.

---

Fonte dos dados: Dados Abertos da Câmara dos Deputados (<https://dadosabertos.camara.leg.br>).
