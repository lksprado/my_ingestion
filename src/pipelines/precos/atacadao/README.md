# Pipeline: Preços Atacadão (inflação pessoal)

Coleta periódica de preços de produtos do mercado onde eu compro, para calcular uma
variação de preços **personalizada** — uma "inflação" da minha cesta real, em vez de
um índice geral.

## Como funciona

O site do Atacadão expõe uma API GraphQL de busca. O `scraper.py` monta a query por
keyword e loja, e o `run.py` percorre o produto cartesiano lojas × keywords,
gravando um CSV (`;`) por combinação:

```
${LAKE_ROOT}/raw/inflation/atacadao/{store_id}_{keyword}_{YYYY-MM-DD}.csv
```

Campos extraídos: `store_id`, `sku`, `category`, `sub_category`, `product_name`,
`brand_name`, `high_price`, `low_price`, mais `keyword` e `extracted_at`.

O `atacadao_etl.py` (`GenericETL`, entidade `precos`) usa essa coleta como extract,
junta **todos** os CSVs do landing em `bronze/inflation/atacadao/atacadao_raw.csv`
(com `source_filename`) e recarrega `raw_atacadao.atacadao_raw` por inteiro. O
`stg_atacadao` do [`my_analytics`](https://github.com/lksprado/my_analytics) lê essa
tabela junto com o seed `seed_atacadao_historico`.

## Configuração

| Arquivo | Conteúdo |
|---|---|
| `atacadao_config.yml` | Paths do lake e tabela destino (contrato do `GenericETL`) |
| `store_config.yml` | Lojas (`region_id`, `sales_channel`, `seller`, `locale`, `search_url`, `operation`). Lojas com `enabled: false` são puladas |
| `products_config.yml` | Lista de keywords sob `keywords:` — aceita string simples ou `{name: ...}` |

Adicionar um produto à cesta é uma linha em `products_config.yml`.

## Como executar

```bash
uv run python -m pipelines.precos.atacadao.atacadao_etl   # coleta do dia + carga
uv run python -m pipelines.precos.atacadao.atacadao_etl --steps transform,load   # recarrega sem coletar
uv run python -m pipelines.precos.atacadao.run        # só a coleta
uv run python -m pipelines.precos.atacadao.historic   # consolida para o seed do dbt
```

O `historic.py` concatena os CSVs mensais de
`${LAKE_ROOT}/bronze/inflation/months/` e grava `minha_inflacao.csv` em
`${SEEDS_ROOT}` — ou seja, entrega direto como seed do data warehouse
[`my_analytics`](https://github.com/lksprado/my_analytics), onde a modelagem acontece.

## Notas

- O landing é o histórico da tabela: **nada pode mover ou apagar** os CSVs de
  `raw/inflation/atacadao`, ou as datas correspondentes somem da raw na carga seguinte.
- ⚠️ Nada neste repo produz `bronze/inflation/months/` (entrada do `historic.py`),
  e o separador difere (`;` na coleta, `,` na leitura): a consolidação mensal é
  manual/externa.
- O `HttpClient` é configurado com retry mais curto (3 tentativas, backoff 0.5) por
  ser scraping de site. Keywords sem resultado são puladas com
  warning; se nenhuma trouxer produto, o extract falha.
- Cada keyword busca **duas páginas** de 100 itens (`after=0` e `after=100`), com
  deduplicação por SKU; a segunda página é pulada se a primeira vier vazia. A API
  devolve `null` (não ausência) em campos vazios, daí os `or {}` no parser.
- A URL da API embute JSON dentro de query params; se a busca voltar vazia para
  tudo, o mais provável é que o `operation` ou o formato de `selectedFacets` tenha
  mudado no site.
