-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04_gold · da Silver para as três respostas
-- MAGIC
-- MAGIC **Lakehouse Sísmico · aula 3 de 4 + desafio 3** · notebook só de SQL
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | **Entra** | `sismos.silver.eventos` · as duas fontes |
-- MAGIC | **Sai** | `sismos.gold.terremotos_por_mes` · 1 linha por mês **e por fonte** |
-- MAGIC | | `sismos.gold.terremotos_por_magnitude` · 1 linha por grau inteiro de magnitude **e por fonte** |
-- MAGIC | | `sismos.gold.terremotos_por_regiao` · 1 linha por região **e por fonte** |
-- MAGIC | **Filtro** | só `tipo = 'earthquake'`: aqui a pergunta é sobre terremoto |
-- MAGIC | **Regra** | `CREATE OR REPLACE`: as Gold são recalculadas inteiras a cada execução |
-- MAGIC
-- MAGIC A pergunta da resseguradora: **onde o chão treme, com que força, com que frequência, e quanto a primeira
-- MAGIC estimativa erra.** Este notebook responde as três primeiras: **com que frequência** (por mês), **com que força**
-- MAGIC (por grau de magnitude) e **onde** (por região). A quarta precisa do Change Data Feed acumulando revisões, e fica
-- MAGIC para a aula 4.
-- MAGIC
-- MAGIC Em todas, a `fonte` fica no grão: o mesmo terremoto grande está no USGS e no EMSC, e somar as duas fontes
-- MAGIC contaria duas vezes.
-- MAGIC
-- MAGIC Por que recalcular inteira, se na Bronze e na Silver a gente fez de tudo para não reprocessar? Porque a Gold é
-- MAGIC **pequena** (dezenas de linhas) e **derivada**: tudo o que ela tem dá para refazer a partir da Silver. Na
-- MAGIC Bronze, o `overwrite` jogaria fora o histórico. Aqui, não há o que perder. E o Delta guarda as versões anteriores
-- MAGIC mesmo assim.

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS sismos;
CREATE SCHEMA  IF NOT EXISTS sismos.gold;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 · Com que frequência: terremotos por mês e por fonte
-- MAGIC A `fonte` entra no `GROUP BY` e vira coluna da Gold. Somar USGS com EMSC daria um número sem sentido: o mesmo
-- MAGIC terremoto grande está nos dois catálogos e seria contado duas vezes. A Gold mostra as duas visões lado a lado,
-- MAGIC e quem lê escolhe.
-- MAGIC
-- MAGIC `count_if` conta as linhas em que a condição é verdadeira: dá várias contagens numa passada só.

-- COMMAND ----------

CREATE OR REPLACE TABLE sismos.gold.terremotos_por_mes
COMMENT 'Terremotos de magnitude >= 2,5 por mês (UTC) e por fonte. Não some as fontes: o mesmo evento está nas duas. Origem: sismos.silver.eventos, tipo = earthquake'
AS
SELECT CAST(date_trunc('MONTH', evento_em) AS DATE) AS mes,
       fonte,
       count(*)                                    AS terremotos,
       round(avg(magnitude), 2)                    AS magnitude_media,
       max(magnitude)                              AS magnitude_max,
       count_if(magnitude >= 5)                    AS m5_ou_mais
FROM sismos.silver.eventos
WHERE tipo = 'earthquake'
GROUP BY ALL
ORDER BY mes, fonte;

SELECT * FROM sismos.gold.terremotos_por_mes ORDER BY mes, fonte;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 · As duas fontes lado a lado
-- MAGIC A Gold tem uma linha por mês e fonte, o formato certo para guardar. Para **ler**, um analista quer as fontes em
-- MAGIC colunas. `FILTER (WHERE ...)` faz isso sem `PIVOT`: cada agregação olha só as linhas da sua fonte.

-- COMMAND ----------

SELECT mes,
       sum(terremotos) FILTER (WHERE fonte = 'usgs') AS usgs,
       sum(terremotos) FILTER (WHERE fonte = 'emsc') AS emsc,
       sum(m5_ou_mais) FILTER (WHERE fonte = 'usgs') AS usgs_m5,
       sum(m5_ou_mais) FILTER (WHERE fonte = 'emsc') AS emsc_m5
FROM sismos.gold.terremotos_por_mes
GROUP BY mes
ORDER BY mes

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Duas leituras:
-- MAGIC - **No total**, o EMSC vê quase o triplo. Ele agrega as redes regionais da Europa e do Mediterrâneo, que
-- MAGIC   registram muito terremoto pequeno que o USGS não cataloga fora dos EUA.
-- MAGIC - **Na magnitude 5 ou mais**, os dois ficam perto. Terremoto grande, a rede global inteira vê.
-- MAGIC
-- MAGIC Quem conta terremoto pequeno mede onde tem sismógrafo, e não onde o chão treme. É o **viés de detecção**, e a
-- MAGIC seção 3 mede isso grau a grau.
-- MAGIC
-- MAGIC Julho tem o maior número de magnitude 5 ou mais nas duas fontes: são as réplicas de Kamchatka. Uma média anual
-- MAGIC esconderia isso.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 · Com que força: terremotos por grau de magnitude
-- MAGIC `floor(magnitude)` leva 4,7 para o grau 4: o grau 4 é o intervalo [4, 5). A Silver só tem magnitude a partir de
-- MAGIC 2,5, então o **grau 2 cobre só [2,5; 3)**, meia faixa. Isso vai no `COMMENT` para ninguém comparar o grau 2 com
-- MAGIC o grau 3 achando que as faixas têm o mesmo tamanho.
-- MAGIC
-- MAGIC O percentual é **dentro da fonte**. O `count(*)` agrega por grau e fonte; por cima dele, a função de janela
-- MAGIC `sum(count(*)) OVER (PARTITION BY fonte)` soma todas as linhas da mesma fonte, sem colapsar o resultado. Sem o
-- MAGIC `PARTITION BY`, o denominador seria o total das duas fontes juntas, e o percentual não diria nada.

-- COMMAND ----------

CREATE OR REPLACE TABLE sismos.gold.terremotos_por_magnitude
COMMENT 'Terremotos por grau inteiro de magnitude (floor: grau 4 = [4, 5)) e por fonte, com o percentual de cada grau dentro da sua fonte. O grau 2 só cobre [2,5; 3), porque a Silver começa em 2,5. Não some as fontes: o mesmo evento está nas duas. Origem: sismos.silver.eventos, tipo = earthquake'
AS
SELECT CAST(floor(magnitude) AS INT)                                         AS grau_magnitude,
       fonte,
       count(*)                                                              AS terremotos,
       round(100 * count(*) / sum(count(*)) OVER (PARTITION BY fonte), 2)    AS pct_na_fonte
FROM sismos.silver.eventos
WHERE tipo = 'earthquake'
GROUP BY ALL
ORDER BY fonte, grau_magnitude;

SELECT * FROM sismos.gold.terremotos_por_magnitude ORDER BY fonte, grau_magnitude;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Lado a lado, com `FILTER` como na seção 2. É aqui que aparece o **viés de detecção**: o EMSC tem muito mais
-- MAGIC terremoto nos graus baixos (redes regionais densas na Europa e no Mediterrâneo), e as duas fontes se aproximam
-- MAGIC conforme o grau sobe. Terremoto grande, a rede global inteira vê.

-- COMMAND ----------

SELECT grau_magnitude,
       sum(terremotos)   FILTER (WHERE fonte = 'usgs') AS usgs,
       sum(terremotos)   FILTER (WHERE fonte = 'emsc') AS emsc,
       sum(pct_na_fonte) FILTER (WHERE fonte = 'usgs') AS usgs_pct,
       sum(pct_na_fonte) FILTER (WHERE fonte = 'emsc') AS emsc_pct,
       round(sum(terremotos) FILTER (WHERE fonte = 'emsc')
           / sum(terremotos) FILTER (WHERE fonte = 'usgs'), 2) AS emsc_por_usgs
FROM sismos.gold.terremotos_por_magnitude
GROUP BY grau_magnitude
ORDER BY grau_magnitude

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4 · Onde: tirando a região do texto
-- MAGIC A região está escondida em `lugar`, com convenções diferentes em cada fonte:
-- MAGIC
-- MAGIC | Fonte | Exemplos de `lugar` |
-- MAGIC |---|---|
-- MAGIC | USGS | `140 km E of Petropavlovsk-Kamchatsky, Russia` · `2025 Kamchatka Peninsula, Russia Earthquake` · `5 km NW of The Geysers, CA` · `south of the Fiji Islands` |
-- MAGIC | EMSC | `TARAPACA, CHILE` · `OFF EAST COAST OF KAMCHATKA` · `OFF E. COAST OF N. ISLAND, N.Z.` · `NEW BRITAIN REGION, P.N.G.` |
-- MAGIC
-- MAGIC **Até onde normalizar.** A regra escolhida é: a região é o **último trecho depois da vírgula** (país, ou estado
-- MAGIC nos EUA), em maiúsculas, que é a convenção Flinn-Engdahl do EMSC. Os passos:
-- MAGIC
-- MAGIC 1. **Um `CASE` por fonte para isolar o trecho.** No USGS, `regexp_replace` tira o ano e o sufixo ` Earthquake`
-- MAGIC    dos eventos que ganharam nome; nas duas, `element_at(split(lugar, ','), -1)` pega o último trecho. Quem não
-- MAGIC    tem vírgula (`south of the Fiji Islands`, `WESTERN TURKEY`) fica com o texto inteiro.
-- MAGIC 2. **Uma limpeza comum.** Um `regexp_replace` tira os qualificadores de posição do começo (`OFF COAST OF`,
-- MAGIC    `NEAR N COAST OF`, `OFFSHORE`, `south of the`, `WESTERN`, `CENTRAL`…) e outro tira o `REGION` / `REG.` do
-- MAGIC    fim. Assim `OFFSHORE GUERRERO, MEXICO`, `WESTERN TEXAS` e `Fiji region` viram `MEXICO`, `TEXAS` e `FIJI`.
-- MAGIC    Exceção: `CENTRAL AMERICA` fica inteiro.
-- MAGIC 3. **Um segundo `CASE` por fonte para as abreviações.** No USGS, as siglas de estado (`CA`, `NV`, `OR`) e
-- MAGIC    `MX`, e `Burma (Myanmar)`. No EMSC, `N.Z.`, `P.N.G.`, `CALIF.`, `ALEUTIAN IS.`, `LEEWARD ISL.` etc. E alguns
-- MAGIC    nomes Flinn-Engdahl que o USGS chama pelo país: `KAMCHATKA` e `KOMANDORSKIYE OSTROVA` viram `RUSSIA`,
-- MAGIC    `ALASKA PENINSULA` vira `ALASKA`, `PHILIPPINE ISLANDS` vira `PHILIPPINES`.
-- MAGIC
-- MAGIC **Onde parei, e por quê.** As regiões de mar e de dorsal oceânica (`MOLUCCA SEA`, `BANDA SEA`,
-- MAGIC `MID-ATLANTIC RIDGE`) e as ilhas sem país no texto (`KURIL ISLANDS`, `ALEUTIAN ISLANDS`) ficam como estão: dar um
-- MAGIC país a elas pede uma tabela de-para Flinn-Engdahl → país, e não dá para tirar do texto. Com a fonte no grão, a
-- MAGIC tabela fica correta mesmo sem alinhar 100% as duas fontes; o que muda é só quão comparáveis ficam lado a lado.
-- MAGIC E o qualificador sai mesmo quando muda o sentido: `south of Africa` vira `AFRICA`.
-- MAGIC
-- MAGIC A regra fica numa view temporária, que alimenta a Gold logo abaixo.

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW eventos_com_regiao AS
WITH trecho AS (
  SELECT fonte, lugar, magnitude, profundidade_km,
         CASE fonte
           WHEN 'usgs' THEN trim(element_at(split(regexp_replace(lugar, '^\\d{4} | Earthquake$', ''), ','), -1))
           WHEN 'emsc' THEN trim(element_at(split(lugar, ','), -1))
         END AS ultimo_trecho
  FROM sismos.silver.eventos
  WHERE tipo = 'earthquake'
),
limpo AS (
  SELECT *,
         upper(regexp_replace(regexp_replace(ultimo_trecho,
           -- qualificadores de posição no começo, repetidos quantas vezes aparecerem
           '^(?i)(?:(?:off|near) (?:the )?(?:\\S+ )?coast of |(?:north|south|east|west)(?:east|west)?(?:ern)? of (?:the )?|(?:north|south|east|west)(?:east|west)?ern |central (?!america)|offshore |greater )+', ''),
           -- "region", "reg." e "rg." no fim
           '(?i)[ ,]*(?:region|reg\\.?|rg\\.)$', '')) AS sem_qualificador
  FROM trecho
)
SELECT fonte, lugar, magnitude, profundidade_km,
       CASE fonte
         WHEN 'usgs' THEN CASE sem_qualificador
                            WHEN 'CA' THEN 'CALIFORNIA'
                            WHEN 'NV' THEN 'NEVADA'
                            WHEN 'OR' THEN 'OREGON'
                            WHEN 'MX' THEN 'MEXICO'
                            WHEN 'BURMA (MYANMAR)' THEN 'MYANMAR'
                            WHEN 'BURMA' THEN 'MYANMAR'
                            WHEN 'PHILIPPINE ISLANDS' THEN 'PHILIPPINES'
                            ELSE sem_qualificador END
         WHEN 'emsc' THEN CASE sem_qualificador
                            WHEN 'N.Z.' THEN 'NEW ZEALAND'
                            WHEN 'NORTH ISLAND OF NEW ZEALAND' THEN 'NEW ZEALAND'
                            WHEN 'SOUTH ISLAND OF NEW ZEALAND' THEN 'NEW ZEALAND'
                            WHEN 'P.N.G.' THEN 'PAPUA NEW GUINEA'
                            WHEN 'PNG.' THEN 'PAPUA NEW GUINEA'
                            WHEN 'CALIF.' THEN 'CALIFORNIA'
                            WHEN 'NJ.' THEN 'NEW JERSEY'
                            WHEN 'MEX.' THEN 'MEXICO'
                            WHEN 'ALEUTIAN IS.' THEN 'ALEUTIAN ISLANDS'
                            WHEN 'LEEWARD ISL.' THEN 'LEEWARD ISLANDS'
                            WHEN 'WINDWARD ISL.' THEN 'WINDWARD ISLANDS'
                            WHEN 'WINDWARD IS.' THEN 'WINDWARD ISLANDS'
                            WHEN 'N. MARIANA ISLANDS' THEN 'NORTHERN MARIANA ISLANDS'
                            WHEN 'N. MARIANA IS.' THEN 'NORTHERN MARIANA ISLANDS'
                            WHEN 'FED. STATES OF MICRONESIA' THEN 'MICRONESIA'
                            WHEN 'GEORGIA (SAK''ART''VELO)' THEN 'GEORGIA'
                            WHEN 'PHILIPPINE ISLANDS' THEN 'PHILIPPINES'
                            WHEN 'KAMCHATKA' THEN 'RUSSIA'
                            WHEN 'KOMANDORSKIYE OSTROVA' THEN 'RUSSIA'
                            WHEN 'ALASKA PENINSULA' THEN 'ALASKA'
                            ELSE sem_qualificador END
       END AS regiao
FROM limpo;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5 · A Gold por região

-- COMMAND ----------

CREATE OR REPLACE TABLE sismos.gold.terremotos_por_regiao
COMMENT 'Terremotos por região e por fonte: total, quantos de magnitude >= 5, magnitude máxima e profundidade média (km). Região = último trecho de lugar depois da vírgula (país, ou estado nos EUA), em maiúsculas, sem qualificadores de posição (OFF COAST OF, WESTERN, south of the...) nem REGION, com abreviações expandidas. Mares, dorsais e ilhas sem país no texto ficam com o nome próprio. Não some as fontes: o mesmo evento está nas duas. Origem: sismos.silver.eventos, tipo = earthquake'
AS
SELECT regiao,
       fonte,
       count(*)                          AS terremotos,
       count_if(magnitude >= 5)          AS m5_ou_mais,
       max(magnitude)                    AS magnitude_max,
       round(avg(profundidade_km), 1)    AS profundidade_media_km
FROM eventos_com_regiao
GROUP BY ALL
ORDER BY fonte, terremotos DESC;

SELECT * FROM sismos.gold.terremotos_por_regiao ORDER BY terremotos DESC LIMIT 30;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC As regiões com mais terremotos de magnitude 5 ou mais, nas duas fontes lado a lado. `RUSSIA` no topo são as
-- MAGIC réplicas de Kamchatka, e só ficam juntas nas duas fontes porque o `KAMCHATKA` do EMSC foi levado para `RUSSIA`.

-- COMMAND ----------

SELECT regiao,
       sum(terremotos)    FILTER (WHERE fonte = 'usgs') AS usgs,
       sum(terremotos)    FILTER (WHERE fonte = 'emsc') AS emsc,
       sum(m5_ou_mais)    FILTER (WHERE fonte = 'usgs') AS usgs_m5,
       sum(m5_ou_mais)    FILTER (WHERE fonte = 'emsc') AS emsc_m5,
       max(magnitude_max)                               AS magnitude_max
FROM sismos.gold.terremotos_por_regiao
GROUP BY regiao
ORDER BY greatest(coalesce(usgs_m5, 0), coalesce(emsc_m5, 0)) DESC
LIMIT 20

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6 · Conferência das três Gold
-- MAGIC Cada Gold reparte os mesmos terremotos de um jeito diferente, então a soma de `terremotos` em cada uma tem que
-- MAGIC bater com a Silver (só `tipo = 'earthquake'`). As quatro colunas devem ter o mesmo número em cada linha. Coluna
-- MAGIC diferente significa que alguma Gold perdeu ou duplicou linhas.

-- COMMAND ----------

SELECT s.fonte,
       s.na_silver,
       (SELECT sum(terremotos) FROM sismos.gold.terremotos_por_mes       WHERE fonte = s.fonte) AS por_mes,
       (SELECT sum(terremotos) FROM sismos.gold.terremotos_por_magnitude WHERE fonte = s.fonte) AS por_magnitude,
       (SELECT sum(terremotos) FROM sismos.gold.terremotos_por_regiao    WHERE fonte = s.fonte) AS por_regiao
FROM (SELECT fonte, count(*) AS na_silver FROM sismos.silver.eventos
      WHERE tipo = 'earthquake' GROUP BY fonte) AS s
ORDER BY s.fonte
