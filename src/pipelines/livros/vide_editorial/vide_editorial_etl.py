"""ETL da Vide Editorial (scraping) -> ``raw_vide_editora.vide_raw_*``.

O extract parseia o HTML e grava no landing a lista de produtos em JSON; o
transform junta todos os JSONs do landing e a carga é full refresh.
``livros_em_destaque`` (home) -> ``vide_raw_home_featured``; ``categorias``
(páginas de categoria) -> ``vide_raw_category_pages``.

Página sem nenhum produto é tratada como falha: é o sintoma de mudança no HTML do
site, e gravar ``[]`` deixaria a DAG verde com a tabela parada.
"""

import logging
from datetime import datetime
from pathlib import Path
from time import sleep
from urllib.parse import parse_qs, urljoin, urlparse

import pandas as pd
from bs4 import BeautifulSoup

from core import (
    Etl,
    HttpClient,
    PipelineConfig,
    concat_landing,
    ensure_some_success,
    run_source,
    write_bronze,
)

logger = logging.getLogger(__name__)
CONFIG_FILE = Path(__file__).parent / "vide_editorial_config.yml"
BASE_URL = "https://videeditorial.com.br/"
# Card de produto do tema t7; o "ver mais" no fim das prateleiras não é produto.
PRODUCT_CARD = "div.t7-nf-card:not(.t7-nf-ver-mais)"


def get_last_page_number(response: str) -> int:
    """Obtem ultima paginacao"""
    soup = BeautifulSoup(response, "html.parser")

    container = soup.select_one("div.pagination.bottom div.links")

    if not container:
        # não tem paginação → só 1 página
        return 1

    page_numbers = []

    for a in container.select("a[href]"):
        href = a["href"]

        # exemplo: /filosofia?page=37
        if "page=" in href:
            qs = parse_qs(urlparse(href).query)
            page = qs.get("page", [None])[0]

            if page and page.isdigit():
                page_numbers.append(int(page))

    if not page_numbers:
        return 1

    return max(page_numbers)


def parse_products_page(
    response: str,
    *,
    container_selector: str,
    item_selector: str,
    source: str,
    has_category: bool = False,
) -> list:
    """Parser genérico de lista de produtos"""
    soup = BeautifulSoup(response, "html.parser")
    products = []

    # Categoria (só para páginas de categoria)
    category_name = None
    if has_category:
        category_tag = soup.select_one("div.page-title h1")
        category_name = category_tag.get_text(strip=True) if category_tag else None

    container = soup.select_one(container_selector)
    if not container:
        logger.warning(f"Container {container_selector} not found")
        return []

    for item in container.select(item_selector):
        # Nome + URL
        name_tag = item.select_one(".t7-nf-title")
        name = name_tag.get_text(strip=True) if name_tag else None

        link_tag = item.select_one("a.t7-nf-title-link[href]")
        url = urljoin(BASE_URL, link_tag["href"]) if link_tag else None

        # Autor
        author_tag = item.select_one(".t7-nf-auth a")
        author_name = author_tag.get_text(strip=True) if author_tag else None

        author_id = None
        if author_tag and "author_id=" in author_tag.get("href", ""):
            author_id = author_tag["href"].split("author_id=")[-1]

        # Preços
        old_tag = item.select_one(".t7-nf-px-old")
        new_tag = item.select_one(".t7-nf-px-new")

        price_old = old_tag.get_text(strip=True) if old_tag else None
        price_new = new_tag.get_text(strip=True) if new_tag else None

        # Desconto: o selo da capa com percentual (ex.: "-46%")
        discount = next(
            (
                text
                for tag in item.select(".t7-nf-badge-stack .t7-nf-badge")
                if "%" in (text := tag.get_text(strip=True))
            ),
            None,
        )

        # Flags
        is_new = bool(item.select_one(".t7-nf-badge-novidade"))

        date_scrap = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        product = {
            "name": name,
            "url": url,
            "author_name": author_name,
            "author_id": author_id,
            "price_old": price_old,
            "price_new": price_new,
            "discount": discount,
            "is_new": is_new,
            "source": source,
            "created_at": date_scrap,
        }

        if has_category:
            product["category"] = category_name

        products.append(product)

    logger.info(f"[{source}] {len(products)} produto(s).")
    return products


def parse_home_sales(response) -> list:
    """Parsea a lista de livros da home page"""
    return parse_products_page(
        response,
        container_selector="#t7-shelf-featured",
        item_selector=PRODUCT_CARD,
        source="home_featured",
        has_category=False,
    )


def parse_content_pages(response) -> list:
    """Parsea a lista de livros de categoria"""
    return parse_products_page(
        response,
        container_selector="div.t7-category-grid",
        item_selector=PRODUCT_CARD,
        source="category_page",
        has_category=True,
    )


# ------------------------------ livros_em_destaque ------------------------------


def _http() -> HttpClient:
    return HttpClient(logger, retries=3, backoff_factor=0.5, timeout=10)


def extract_livros_em_destaque(cfg: PipelineConfig) -> None:
    http = _http()
    html = http.get_text(cfg.url_base)
    if html is None:
        raise RuntimeError(f"Extract falhou: {cfg.url_base}")
    products = parse_home_sales(html)
    if not products:
        raise RuntimeError(f"Nenhum produto em {cfg.url_base}: o HTML mudou?")
    http.save_json(products, cfg.landing_dir, cfg.landing_file)


def _parse_destaques(path: Path) -> pd.DataFrame:
    df = pd.read_json(path)
    df["source_filename"] = path.name
    return df


def transform_livros_em_destaque(cfg: PipelineConfig) -> None:
    pattern = cfg.options["file_pattern"]
    write_bronze(cfg, concat_landing(cfg, _parse_destaques, pattern))


# ------------------------------ categorias ------------------------------


def extract_categorias(cfg: PipelineConfig) -> None:
    """Todas as páginas de cada categoria de ``options.hrefs``."""
    http = _http()

    def save_page(html: str, name: str, page: int) -> bool:
        products = parse_content_pages(html)
        if not products:
            logger.warning(f"{name}: página {page} sem produtos")
            return False
        filename = cfg.landing_file.format(name=name, page=page)
        http.save_json(products, cfg.landing_dir, filename)
        return True

    delay = float(cfg.options.get("delay", 1.0))
    pedidas = falhas = 0

    for item in cfg.options["hrefs"]:
        name, link = item["name"], item["link"]
        sep = "&" if "?" in link else "?"
        html = http.get_text(f"{link}{sep}page=1")
        pedidas += 1
        if html is None:
            falhas += 1
            continue
        last_page = get_last_page_number(html)
        logger.info(f"{name}: {last_page} pagina(s)")
        if not save_page(html, name, 1):
            falhas += 1
        for page in range(2, last_page + 1):
            sleep(delay)
            html = http.get_text(f"{link}{sep}page={page}")
            pedidas += 1
            if html is None or not save_page(html, name, page):
                falhas += 1
    ensure_some_success(pedidas, falhas, "página(s)", log=logger)


def _parse_categorias(path: Path) -> pd.DataFrame:
    # Sem inferência de tipos: o valor vai para a raw como foi coletado.
    df = pd.read_json(path, dtype=False, convert_dates=False)
    # O dbt deriva a categoria do nome do arquivo.
    return df.assign(source_filename=path.name)


def transform_categorias(cfg: PipelineConfig) -> None:
    write_bronze(cfg, concat_landing(cfg, _parse_categorias))


ETLS = {
    "livros_em_destaque": Etl(
        extract=extract_livros_em_destaque, transform=transform_livros_em_destaque
    ),
    "categorias": Etl(extract=extract_categorias, transform=transform_categorias),
}

if __name__ == "__main__":
    run_source(CONFIG_FILE, ETLS)
    # uv run python -m pipelines.livros.vide_editorial.vide_editorial_etl [entidade ...]
