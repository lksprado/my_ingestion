# Pipeline: Vide Editorial

Coletor de livros e promoções do site da **Vide Editorial**. Extrai listas de
produtos (home e categorias), pagina automaticamente, salva JSON no lake e carrega
no Postgres. ETL em `vide_editorial_etl.py` (parsers inclusos); configuração em
`vide_editorial_config.yml`.

## O que coleta

| Entidade | Fluxo | Destino |
|---|---|---|
| `livros_em_destaque` | HTML da home → JSON por dia no landing → bronze CSV → tabela | `raw_vide_editora.vide_raw_home_featured` |
| `categorias` | Páginas de categoria (`options.hrefs`) → JSON por página e data no landing → bronze CSV → tabela | `raw_vide_editora.vide_raw_category_pages` |

`parse_products_page` e `get_last_page_number` concentram os seletores BeautifulSoup e a descoberta de paginação.

## Como executar

```bash
uv run python -m pipelines.livros.vide_editorial.vide_editorial_etl livros_em_destaque
uv run python -m pipelines.livros.vide_editorial.vide_editorial_etl categorias
```

Saída dos arquivos: `raw/vide/destaques/vide_livros_em_destaque_{data}.json` para a
home e `raw/vide/paginas/{categoria}_page_{n}_{data}.json` para as categorias. O bronze
de cada entidade concatena **todos** os JSONs do seu landing com a coluna
`source_filename`; a carga é full refresh. O landing é o histórico das tabelas:
**nada pode mover ou apagar** esses JSONs.

## Configuração de categorias

```yaml
sources:
  categorias:
    options:
      delay: 1.2
      hrefs:
        - name: filosofia
          link: https://videeditorial.com.br/filosofia
```

A paginação é descoberta sozinha (`get_last_page_number`), então basta o link da
primeira página. Entre requisições há um `sleep` de `options.delay` para não
martelar o site.

## Campos extraídos

`name`, `url`, `author_name`, `author_id`, `price_old`, `price_new`, `discount`,
`is_new`, `source`, `created_at` e `category` (só nas páginas de categoria).

## Notas

- Credenciais do banco vêm do `.env` da raiz (perfil `DB__<ENV>__*`); o schema é a
  chave `db_schema` do YAML.
- Página sem nenhum produto conta como falha e não grava JSON. O extract falha se a
  home vier vazia ou se nenhuma página de categoria trouxer produto.
- Se o site mudar o HTML, os seletores a ajustar estão em
  `parse_products_page` (`PRODUCT_CARD`, `.t7-nf-title`, `.t7-nf-px-new`, etc.) e os
  containers em `parse_home_sales` e `parse_content_pages`.
