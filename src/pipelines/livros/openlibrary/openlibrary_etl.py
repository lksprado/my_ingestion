"""ETL da Open Library (Books API) -> ``raw_openlibrary.livros``.

extract: ISBNs válidos de ``options.seed_table`` (seed do dbt, lida de
``settings.models_target``) sem JSON no landing ->
``GET /api/books?bibkeys=ISBN:<isbn>`` -> um JSON por ISBN. Grava também a
lista de ISBNs da seed atual em ``options.chaves_file``. transform: só os JSONs
desses ISBNs -> uma linha por livro. load: full refresh (``write: truncate``).
"""

import json
import logging
from pathlib import Path

import pandas as pd

from core import (
    Etl,
    HttpClient,
    PipelineConfig,
    PostgresClient,
    ensure_some_success,
    normalizar_isbn,
    read_ids,
    run_source,
    write_bronze_streaming,
    write_csv,
)
from settings import settings

logger = logging.getLogger(__name__)
CONFIG_FILE = Path(__file__).parent / "openlibrary_config.yml"

# A Open Library pede que clientes automatizados se identifiquem; genérico, sem
# contato pessoal.
HEADERS = {"User-Agent": "my_ingestion/livros"}

CAMPOS = [
    "key",
    "title",
    "subtitle",
    "by_statement",
    "publish_date",
    "number_of_pages",
    "pagination",
    "url",
]
# Listas de objetos {name, url}: vira texto com os nomes.
LISTAS_NOME = ["authors", "publishers", "publish_places", "subjects"]
# coluna -> chave em identifiers
IDENTIFICADORES = {
    "isbn_10": "isbn_10",
    "isbn_13": "isbn_13",
    "oclc": "oclc",
    "openlibrary_id": "openlibrary",
}
CLASSIFICACOES = ["lc_classifications", "dewey_decimal_class"]

Livro = tuple[str, str | None, str]  # (título, autor, ISBN)


def chave(isbn: str) -> str:
    """Chave do landing: o ISBN normalizado (``857326120X`` -> ``857326120x``)."""
    return isbn.lower()


def _juntar(valores: list | None) -> str | None:
    return ", ".join(str(v) for v in valores) if valores else None


def _nomes(itens: list | None) -> str | None:
    return _juntar([i.get("name") for i in itens or [] if i.get("name")])


def parse_landing(content: dict) -> pd.DataFrame:
    """Um JSON do landing -> uma linha. ``isbn_consultado`` é o da seed; os
    ISBNs da resposta (``isbn_10``/``isbn_13``) podem vir só num dos formatos."""
    resposta = content["resposta"]
    identificadores = resposta.get("identifiers") or {}
    classificacoes = resposta.get("classifications") or {}
    notes = resposta.get("notes")
    return pd.DataFrame(
        [
            {
                "isbn_consultado": content["isbn"],
                **{c: resposta.get(c) for c in CAMPOS},
                **{c: _nomes(resposta.get(c)) for c in LISTAS_NOME},
                **{
                    c: _juntar(identificadores.get(k))
                    for c, k in IDENTIFICADORES.items()
                },
                **{c: _juntar(classificacoes.get(c)) for c in CLASSIFICACOES},
                "notes": notes.get("value") if isinstance(notes, dict) else notes,
                "cover_url": (resposta.get("cover") or {}).get("large"),
            }
        ]
    )


def read_livros(cfg: PipelineConfig) -> list[Livro]:
    """Trios (título, autor, ISBN) da seed com ISBN válido, um por ISBN (volumes
    que dividem o ISBN geram uma consulta só)."""
    opts = cfg.options
    db = PostgresClient(settings.models_target, log=logger)
    df = db.read_sql(
        f'SELECT "{opts["seed_column"]}" AS titulo, '
        f'"{opts["author_column"]}" AS autor, '
        f'"{opts["isbn_column"]}" AS isbn FROM {opts["seed_table"]}'
    )
    livros: dict[str, Livro] = {}
    for titulo, autor, isbn in df.itertuples(index=False):
        isbn = normalizar_isbn(isbn) if pd.notna(isbn) else None
        if isbn and isbn not in livros:
            titulo = str(titulo).strip() if pd.notna(titulo) else ""
            autor = str(autor).strip() if pd.notna(autor) else ""
            livros[isbn] = (titulo, autor or None, isbn)
    return list(livros.values())


def _landing_path(cfg: PipelineConfig, key: str) -> Path:
    return cfg.landing_dir / cfg.landing_file.format(slug=key)


def extract(cfg: PipelineConfig) -> None:
    livros = read_livros(cfg)
    chaves = pd.DataFrame({"chave": [chave(isbn) for *_, isbn in livros]})
    write_csv(chaves, cfg.parameter_dir, cfg.options["chaves_file"], sep=",")

    pendentes = [
        livro for livro in livros if not _landing_path(cfg, chave(livro[2])).exists()
    ]
    if not pendentes:
        logger.info("Nenhum ISBN novo na seed.")
        return

    http = HttpClient(logger, retries=3, backoff_factor=1.0, timeout=15)
    falhas = nao_encontrados = 0
    for titulo, autor, isbn in pendentes:
        bibkey = f"ISBN:{isbn}"
        logger.info(f"GET books {bibkey} ({titulo!r} / {autor!r})")
        data = http.get_json(
            cfg.url_base,
            params={"bibkeys": bibkey, "jscmd": "data", "format": "json"},
            headers=HEADERS,
        )
        if data is None:
            falhas += 1
            continue
        # Não encontrado vem 200 com {}: não é falha (ISBN fora do catálogo
        # deixaria o extract vermelho todo dia). Fica pendente.
        if not isinstance(data, dict) or not data.get(bibkey):
            logger.warning(f"ISBN não encontrado: {isbn} ({titulo!r}); fica pendente")
            nao_encontrados += 1
            continue
        http.save_json(
            {"isbn": isbn, "titulo": titulo, "autor": autor, "resposta": data[bibkey]},
            cfg.landing_dir,
            cfg.landing_file.format(slug=chave(isbn)),
        )
    if nao_encontrados:
        logger.warning(f"{nao_encontrados} ISBN(s) não encontrado(s), ficam pendentes.")
    ensure_some_success(len(pendentes), falhas, "ISBN(s)", log=logger)


def _parse_file(path: Path) -> pd.DataFrame:
    with open(path, encoding="utf-8") as fp:
        return parse_landing(json.load(fp))


def transform(cfg: PipelineConfig) -> None:
    """Só os JSONs dos ISBNs da seed atual: ISBN que saiu ou mudou na seed fica
    no landing, mas não no bronze."""
    chaves = read_ids(cfg.parameter_dir / cfg.options["chaves_file"], "chave")
    files = [p for k in chaves if (p := _landing_path(cfg, k)).exists()]
    write_bronze_streaming(cfg, files, _parse_file)


ETLS = {"livros": Etl(extract=extract, transform=transform)}

if __name__ == "__main__":
    run_source(CONFIG_FILE, ETLS)
    # uv run python -m pipelines.livros.openlibrary.openlibrary_etl [--steps load]
