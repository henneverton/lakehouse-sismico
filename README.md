# lakehouse-sismico

Pipeline medalhão (Bronze → Silver → Gold) de terremotos no Databricks, com dados de dois catálogos sísmicos:
**USGS** e **EMSC**.

A pergunta de negócio, de uma resseguradora: **onde o chão treme, com que força, com que frequência, e quanto a
primeira estimativa erra.** As três primeiras partes são respondidas pela Gold. A quarta depende do Change Data Feed
da Silver acumulando revisões (aula 4).

## Arquitetura

```
API FDSN (USGS, EMSC)
   │  bronze_ingestao.py  (/count + /query, mês a mês, magnitude >= 2,5)
   ▼
/Volumes/sismos/bronze/landing/terremotos/<fonte>/ano=AAAA/mes=MM.geojson
   │  Auto Loader (um checkpoint por fonte)
   ▼
sismos.bronze.<fonte>_raw          1 linha = 1 resposta da API, guardada como veio
   │  03_silver.py  (explode, normalizar_<fonte>, MERGE por (fonte, id))
   ▼
sismos.silver.eventos              1 linha = 1 evento por fonte, na revisão mais nova
   │  04_gold.sql   (só tipo = 'earthquake', CREATE OR REPLACE)
   ▼
sismos.gold.terremotos_por_mes · terremotos_por_magnitude · terremotos_por_regiao
```

## Notebooks

| Notebook | Parâmetros | Entra | Sai |
|---|---|---|---|
| [bronze_ingestao.py](bronze_ingestao.py) | `fonte` (`usgs`/`emsc`) · `ano` · `extrair` (`sim`/`nao`) | API FDSN da fonte | landing no volume + `sismos.bronze.<fonte>_raw` |
| [03_silver.py](03_silver.py) | `fonte` (`usgs`/`emsc`) · `simular_revisao` (`nao`/`sim`, só aula, só `usgs`) | `sismos.bronze.<fonte>_raw` | `sismos.silver.eventos` |
| [04_gold.sql](04_gold.sql) | — | `sismos.silver.eventos` | as três tabelas Gold |

### Bronze

- Um notebook só para todas as fontes. O que muda de uma fonte para outra fica só no dicionário `FONTES`. Para
  adicionar uma fonte, basta incluir uma entrada nele.
- A Bronze guarda o JSON como veio. Renomear campos é trabalho da Silver.
- **Um checkpoint por fonte** (`/Volumes/sismos/bronze/checkpoints/terremotos/<fonte>`). Se duas fontes usarem o mesmo
  checkpoint, a carga falha com `LOCATION_OVERLAP`, ou, fora do Unity Catalog, mistura arquivos e schemas sem avisar.
- `extrair=nao` pula a chamada à API e só carrega o que já está na landing (o plano B).

Diferenças de contrato entre as fontes, apesar de as duas seguirem o padrão FDSN:

| | USGS | EMSC |
|---|---|---|
| `format` | `geojson` | `json` (sem ele, o `/count` responde XML) |
| limite por pedido | vem no `/count` (`maxAllowed`) | 20.000, documentado, não vem na resposta |
| pedido grande demais | `400` | `413` |
| `endtime` só com data | exclusivo | inclui o dia inteiro, por isso a janela sempre leva hora |

### Silver

Tabela `sismos.silver.eventos`, com schema explícito e `COMMENT` em cada coluna. Ela cumpre quatro regras:

1. **Grão:** uma linha por evento. O array `features` é transformado em linhas com `explode`.
2. **Tipo:** uma função `normalizar_<fonte>` traduz cada fonte para um contrato único (datas em UTC, nomes, vocabulário).
3. **Escopo:** nenhum evento é descartado. A coluna `tipo` diz o que é cada um (`earthquake`, `mining explosion`,
   `emsc:<código>`…), e o filtro fica para a Gold.
4. **Versão:** `MERGE` por `(fonte, id)`, decidido por `atualizado_em`. Revisão mais nova atualiza a linha e versão mais
   velha é ignorada. Rodar de novo não altera nenhuma linha.

O Change Data Feed (`delta.enableChangeDataFeed`) fica ligado desde a criação da tabela. A `PRIMARY KEY` só documenta
a chave: quem impede duplicata é o `MERGE`.

### Gold

As três tabelas são recalculadas inteiras a cada execução e consideram só `tipo = 'earthquake'`. A `fonte` sempre faz
parte do grão, porque somar as duas fontes contaria duas vezes o mesmo terremoto.

| Tabela | Grão | Responde |
|---|---|---|
| `sismos.gold.terremotos_por_mes` | mês × fonte | com que frequência |
| `sismos.gold.terremotos_por_magnitude` | grau inteiro (`floor`) × fonte, com % dentro da fonte | com que força |
| `sismos.gold.terremotos_por_regiao` | região × fonte | onde |

A região é tirada do texto de `lugar`: o último trecho depois da vírgula, em maiúsculas, sem qualificadores de
posição e com as abreviações de cada fonte resolvidas.

Observações:
- O grau 2 cobre só a faixa [2,5; 3), metade das outras, porque a extração começa em magnitude 2,5.
- O EMSC registra quase o triplo de eventos do USGS por causa das redes regionais densas na Europa e no
  Mediterrâneo. É viés de detecção, e some a partir da magnitude 5.

## Unity Catalog

| Objeto | Uso |
|---|---|
| catálogo `sismos` | — |
| schemas `bronze`, `silver`, `gold` | uma camada cada |
| volume `sismos.bronze.landing` | arquivos GeoJSON brutos |
| volume `sismos.bronze.checkpoints` | checkpoints do Auto Loader |

Os notebooks criam esses objetos com `IF NOT EXISTS`. Não é preciso preparar nada antes.

## Execução com Databricks Asset Bundle

O projeto é um Databricks Asset Bundle ([databricks.yml](databricks.yml)). Ele cria o job `pipeline_sismico`
([resources/pipeline_sismico.job.yml](resources/pipeline_sismico.job.yml)) em computação serverless (environment 6):

```
bronze_usgs ──► silver_usgs ──┐
                              ├──► silver_emsc ──► gold
bronze_emsc ──────────────────┘
```

As duas cargas da Bronze rodam em paralelo, porque cada fonte tem sua tabela e seu checkpoint. As duas da Silver rodam
em sequência, para os dois `MERGE` não gravarem em `sismos.silver.eventos` ao mesmo tempo.

Pré-requisito: Databricks CLI autenticada no perfil `lakehouse`.

```bash
databricks bundle validate                               # confere a configuração
databricks bundle deploy                                 # envia notebooks e cria/atualiza o job (target dev)
databricks bundle run pipeline_sismico                   # roda com ano=2025
databricks bundle run pipeline_sismico --params ano=2024 # outro ano
```

Os notebooks também rodam soltos, direto no workspace, informando os parâmetros pelos widgets. Nesse caso, rode a
Bronze e a Silver uma vez para cada fonte e a Gold por último.
