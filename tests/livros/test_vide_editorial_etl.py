import json

import pandas as pd
import pytest

from core import PipelineConfig
from pipelines.livros.vide_editorial import vide_editorial_etl as vide

SEM_PRODUTOS = "<html><body><div class='layout-novo'></div></body></html>"
CARD = """
<div class="t7-nf-card">
  <div class="t7-nf-cover"><div class="t7-nf-badge-stack">
    <div class="t7-nf-badge super">-20%</div>
  </div></div>
  <div class="t7-nf-body">
    <div class="t7-nf-badges-row">{novidade}</div>
    <div class="t7-nf-auth">
      <a href="/index.php?route=product/author&amp;author_id=714">Autor A</a>
    </div>
    <a class="t7-nf-title-link" href="livro-a">
      <div class="t7-nf-title">Livro A</div>
    </a>
    <div class="t7-nf-px">
      <span class="t7-nf-px-old">R$ 100,00</span>
      <span class="t7-nf-px-new">R$ 80,00</span>
    </div>
  </div>
</div>
"""
NOVIDADE = '<span class="t7-nf-badge-novidade">Novidade</span>'
VER_MAIS = '<div class="t7-nf-card t7-nf-ver-mais"><a href="/mais">Ver mais</a></div>'
HOME = f"""
<div class="t7-shelf" id="t7-shelf-featured">{CARD.format(novidade="")}{VER_MAIS}</div>
<div class="t7-shelf" id="t7-shelf-w172">{CARD.format(novidade="")}</div>
"""
COM_PRODUTO = f"""
<div class="page-title"><h1>Filosofia</h1></div>
<div class="row t7-category-grid">
  <div class="col">{CARD.format(novidade=NOVIDADE)}</div>
</div>
"""


def _cfg(tmp_path, **kwargs) -> PipelineConfig:
    return PipelineConfig(
        landing_dir=tmp_path / "raw",
        bronze_dir=tmp_path / "bronze",
        bronze_file="vide.csv",
        **kwargs,
    )


def _cfg_categorias(tmp_path) -> PipelineConfig:
    return _cfg(
        tmp_path,
        landing_file="{name}_page_{page}.json",
        options={
            "delay": 0,
            "hrefs": [
                {"name": "historia", "link": "https://vide/historia"},
                {"name": "politica", "link": "https://vide/politica"},
            ],
        },
    )


def _site(monkeypatch, responder) -> None:
    monkeypatch.setattr(
        vide.HttpClient, "get_text", lambda self, url, **kwargs: responder(url)
    )


@pytest.mark.parametrize(
    ("entidade", "tabela", "pasta"),
    [
        ("livros_em_destaque", "vide_raw_home_featured", "destaques"),
        ("categorias", "vide_raw_category_pages", "paginas"),
    ],
)
def test_config_aponta_para_a_tabela_lida_pelo_dbt(entidade, tabela, pasta):
    cfg = PipelineConfig.from_yaml(
        vide.CONFIG_FILE, entidade, env="dev", criar_dirs=False
    )

    assert (cfg.db_schema, cfg.db_table) == ("raw_vide_editora", tabela)
    assert (cfg.load, cfg.write) == ("table", "truncate")
    assert cfg.landing_dir.parts[-3:] == ("raw", "vide", pasta)


def test_transform_categorias_junta_as_datas_e_ignora_arquivo_vazio(tmp_path):
    cfg = _cfg_categorias(tmp_path)
    produto = {
        "name": "Livro A",
        "author_id": "0714",
        "price_old": None,
        "price_new": "187,07",
        "is_new": False,
        "created_at": "2026-09-11 07:08:11",
    }
    for data, conteudo in {
        "2026-09-11": [produto],
        "2026-09-14": [{**produto, "created_at": "2026-09-14 12:13:04"}],
        "2026-12-18": [],
    }.items():
        path = cfg.landing_dir / f"politica_page_1_{data}.json"
        path.write_text(json.dumps(conteudo))

    vide.transform_categorias(cfg)

    df = pd.read_csv(cfg.bronze_filepath, sep=";", dtype=str)
    assert df["source_filename"].tolist() == [
        "politica_page_1_2026-09-11.json",
        "politica_page_1_2026-09-14.json",
    ]
    assert df["created_at"].tolist() == ["2026-09-11 07:08:11", "2026-09-14 12:13:04"]
    assert df["author_id"].tolist() == ["0714", "0714"]
    assert df["price_new"].tolist() == ["187,07", "187,07"]
    assert df["price_old"].isna().all()


def test_parse_home_sales_le_so_a_prateleira_de_destaques():
    (produto,) = vide.parse_home_sales(HOME)

    assert {k: v for k, v in produto.items() if k != "created_at"} == {
        "name": "Livro A",
        "url": "https://videeditorial.com.br/livro-a",
        "author_name": "Autor A",
        "author_id": "714",
        "price_old": "R$ 100,00",
        "price_new": "R$ 80,00",
        "discount": "-20%",
        "is_new": False,
        "source": "home_featured",
    }


def test_parse_content_pages_le_categoria_e_novidade():
    (produto,) = vide.parse_content_pages(COM_PRODUTO)

    assert produto["category"] == "Filosofia"
    assert produto["is_new"] is True
    assert produto["source"] == "category_page"
    assert produto["price_new"] == "R$ 80,00"


def test_extract_destaques_falha_sem_produto(tmp_path, monkeypatch):
    _site(monkeypatch, lambda url: SEM_PRODUTOS)
    cfg = _cfg(tmp_path, url_base="https://vide/", landing_file="destaques.json")

    with pytest.raises(RuntimeError, match="Nenhum produto"):
        vide.extract_livros_em_destaque(cfg)

    assert not list(cfg.landing_dir.glob("*.json"))


def test_extract_categorias_falha_sem_nenhum_produto(tmp_path, monkeypatch):
    _site(monkeypatch, lambda url: SEM_PRODUTOS)
    cfg = _cfg_categorias(tmp_path)

    with pytest.raises(RuntimeError, match="sem nenhum sucesso"):
        vide.extract_categorias(cfg)

    assert not list(cfg.landing_dir.glob("*.json"))


def test_extract_categorias_segue_com_falha_parcial(tmp_path, monkeypatch):
    _site(monkeypatch, lambda url: COM_PRODUTO if "historia" in url else SEM_PRODUTOS)
    cfg = _cfg_categorias(tmp_path)

    vide.extract_categorias(cfg)

    (arquivo,) = cfg.landing_dir.glob("*.json")
    assert arquivo.name == "historia_page_1.json"
    assert json.loads(arquivo.read_text())[0]["author_id"] == "714"
