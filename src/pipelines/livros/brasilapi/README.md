# BrasilAPI ISBN

Enriquece os livros da biblioteca pessoal com dados dos catálogos brasileiros (CBL, Mercado
Editorial e outros provedores) pela [BrasilAPI](https://brasilapi.com.br/docs#tag/ISBN)
(`GET /api/isbn/v1/<isbn>`), sem chave. Só busca por ISBN: livro sem ISBN na seed fica de fora
(para esses, ver [`google_books`](../google_books/README.md)). ETL em `brasilapi_etl.py`;
configuração em `brasilapi_config.yml`.

## O que coleta

| Entidade | Fluxo | Destino |
|---|---|---|
| `livros` | ISBNs da seed → um JSON por ISBN no landing → bronze CSV → tabela | `raw_brasilapi.livros` |

Uma linha por ISBN encontrado: `isbn_consultado` (o ISBN da seed, normalizado — chave para cruzar
com a seed) e `isbn`, `title`, `subtitle`, `authors`, `publisher`, `synopsis`, `year`, `format`,
`page_count`, `subjects`, `location`, `retail_price`, `cover_url`, `provider` da resposta, com
`dimensions` aberto em `width`, `height` e `dimension_unit`. Listas (`authors`, `subjects`) vêm
separadas por `", "`; `retail_price`, quando objeto, vem como JSON.

## Dependências

Os ISBNs vêm da seed do dbt `seeds.seed_biblioteca` (colunas `livros`, `autor` e `isbn`), lida de
`settings.models_target` — `analytics_dev` em dev. Rode o `dbt seed` antes quando a lista mudar.
Tabela e colunas ficam em `options.seed_table`/`seed_column`/`author_column`/`isbn_column`.
O ISBN pode ser ISBN-10 ou ISBN-13 (hífens e espaços são ignorados, `normalizar_isbn` da core);
`0`, vazio ou valor fora desses formatos fica de fora.

## Como executar

```bash
uv run python -m pipelines.livros.brasilapi.brasilapi_etl
uv run python -m pipelines.livros.brasilapi.brasilapi_etl --steps transform,load
```

## Armadilhas

- **Incremental por ISBN**: o landing guarda um JSON por ISBN normalizado, e o extract só consulta
  o que não tem JSON. Corrigir o ISBN na seed gera nova consulta. Para refazer uma consulta,
  apague o JSON.
- **Não encontrado é HTTP 400**: a API responde `400 "ISBN inválido"` tanto para ISBN malformado
  quanto para ISBN que nenhum provedor conhece. Não é gravado nem conta como falha: fica pendente
  e é consultado de novo a cada execução, com WARNING. Erro de rede/5xx conta como falha (o
  extract só falha se todos falharem).
- **O `isbn` da resposta pode vir em outro formato** (pedir o ISBN-13 e receber o ISBN-10): cruze
  com a seed por `isbn_consultado`.
- **ISBN repetido na seed** (volumes de uma mesma edição) gera uma consulta e uma linha só; o
  título/autor gravados no JSON (só para rastreio) são os da primeira linha da seed.
- **Só a seed atual vai para a tabela**: o extract grava os ISBNs da seed em
  `parameters/chaves_seed.csv`, e o transform lê só os JSONs deles. Rodar `--steps transform`
  sem o extract usa a lista da última extração.
- Muitos itens vêm com `authors` vazio e quase todos os campos nulos (só título e editora).
