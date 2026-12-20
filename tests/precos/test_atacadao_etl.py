import pandas as pd
import pytest

from core import PipelineConfig
from pipelines.precos.atacadao import run
from pipelines.precos.atacadao.atacadao_etl import CONFIG_FILE, extract, transform

HEADER = (
    "store_id;sku;category;sub_category;product_name;brand_name;"
    "high_price;low_price;keyword;extracted_at\n"
)


def _cfg(tmp_path) -> PipelineConfig:
    return PipelineConfig(
        landing_dir=tmp_path / "raw",
        bronze_dir=tmp_path / "bronze",
        bronze_file="atacadao_raw.csv",
    )


def test_config_aponta_para_a_tabela_lida_pelo_dbt():
    cfg = PipelineConfig.from_yaml(CONFIG_FILE, "precos", env="dev", criar_dirs=False)

    assert (cfg.db_schema, cfg.db_table) == ("raw_atacadao", "atacadao_raw")
    assert (cfg.load, cfg.write) == ("table", "truncate")
    assert cfg.landing_dir.parts[-3:] == ("raw", "inflation", "atacadao")


def test_transform_junta_todas_as_datas_do_landing(tmp_path):
    cfg = _cfg(tmp_path)
    (cfg.landing_dir / "atacadao_vinho_2026-08-30.csv").write_text(
        HEADER + "atacadao;36151;Bebidas;Vinhos;Vinho 1L;Pérgola;28.9;27.0;"
        "Vinho;2026-08-30\n"
    )
    (cfg.landing_dir / "atacadao_vinho_2026-09-14.csv").write_text(
        HEADER + "atacadao;36151;Bebidas;Vinhos;Vinho 1L;Pérgola;29.9;27.9;"
        "Vinho;2026-09-14\n"
    )

    transform(cfg)

    df = pd.read_csv(cfg.bronze_filepath, sep=";", dtype=str)
    assert df["extracted_at"].tolist() == ["2026-08-30", "2026-09-14"]
    assert df["sku"].tolist() == ["36151", "36151"]
    assert df["high_price"].tolist() == ["28.9", "29.9"]
    assert df["low_price"].tolist() == ["27.0", "27.9"]
    assert df["source_filename"].tolist() == [
        "atacadao_vinho_2026-08-30.csv",
        "atacadao_vinho_2026-09-14.csv",
    ]


def test_extract_falha_sem_nenhum_produto(tmp_path, monkeypatch):
    monkeypatch.setattr(run.AtacadaoScraper, "search", lambda self, keyword: [])

    with pytest.raises(RuntimeError, match="sem nenhum sucesso"):
        extract(_cfg(tmp_path))


def test_extract_segue_com_falha_parcial(tmp_path, monkeypatch):
    monkeypatch.setattr(run, "load_keywords", lambda path: ["Vinho", "Arroz"])
    monkeypatch.setattr(
        run.AtacadaoScraper,
        "search",
        lambda self, keyword: [{"sku": "1"}] if keyword == "Vinho" else [],
    )
    cfg = _cfg(tmp_path)

    extract(cfg)

    assert len(list(cfg.landing_dir.glob("atacadao_vinho_*.csv"))) == 1
