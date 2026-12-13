# Open Library

Enriquece os livros da biblioteca pessoal com dados da
[Open Library Books API](https://openlibrary.org/dev/docs/api/books)
(`GET /api/books?bibkeys=ISBN:<isbn>&jscmd=data&format=json`), sem chave. Só busca por ISBN:
livro sem ISBN na seed fica de fora (para esses, ver [`google_books`](../google_books/README.md)).
Cobre bem edições estrangeiras. ETL em `openlibrary_etl.py`; configuração em
`openlibrary_config.yml`.

## O que coleta

| Entidade | Fluxo | Destino |
|---|---|---|
| `livros` | ISBNs da seed → um JSON por ISBN no landing → bronze CSV → tabela | `raw_openlibrary.livros` |

Uma linha por ISBN encontrado: `isbn_consultado` (o ISBN da seed, normalizado — chave para cruzar
com a seed) e `key`, `title`, `subtitle`, `by_statement`, `publish_date`, `number_of_pages`,
`pagination`, `url`, `notes` da resposta; `authors`, `publishers`, `publish_places` e `subjects`
com os nomes separados por `", "`; `isbn_10`, `isbn_13`, `oclc` e `openlibrary_id` de
`identifiers`; `lc_classifications` e `dewey_decimal_class` de `classifications`; `cover_url`
(capa grande). Ficam de fora `excerpts`, `links`, `ebooks` e `subject_places/people/times`
(estão no JSON do landing).

## Dependências

Os ISBNs vêm da seed do dbt `seeds.seed_biblioteca` (colunas `livros`, `autor` e `isbn`), lida de
`settings.models_target` — `analytics_dev` em dev. Rode o `dbt seed` antes quando a lista mudar.
Tabela e colunas ficam em `options.seed_table`/`seed_column`/`author_column`/`isbn_column`.
O ISBN pode ser ISBN-10 ou ISBN-13 (hífens e espaços são ignorados, `normalizar_isbn` da core);
`0`, vazio ou valor fora desses formatos fica de fora.

## Como executar

```bash
uv run python -m pipelines.livros.openlibrary.openlibrary_etl
uv run python -m pipelines.livros.openlibrary.openlibrary_etl --steps transform,load
```

## Armadilhas

- **Incremental por ISBN**: o landing guarda um JSON por ISBN normalizado, e o extract só consulta
  o que não tem JSON. Corrigir o ISBN na seed gera nova consulta. Para refazer uma consulta,
  apague o JSON.
- **Não encontrado é HTTP 200 com `{}`**: não é gravado nem conta como falha; fica pendente e é
  consultado de novo a cada execução, com WARNING. Erro de rede/5xx conta como falha (o extract só
  falha se todos falharem).
- **Os ISBNs da resposta podem vir só num formato** (pedir o ISBN-13 e só haver `isbn_10`): cruze
  com a seed por `isbn_consultado`.
- **ISBN repetido na seed** (volumes de uma mesma edição) gera uma consulta e uma linha só; o
  título/autor gravados no JSON (só para rastreio) são os da primeira linha da seed.
- **Só a seed atual vai para a tabela**: o extract grava os ISBNs da seed em
  `parameters/chaves_seed.csv`, e o transform lê só os JSONs deles. Rodar `--steps transform`
  sem o extract usa a lista da última extração.
- As requisições levam um `User-Agent` genérico (`my_ingestion/livros`), como a Open Library pede a
  clientes automatizados.
