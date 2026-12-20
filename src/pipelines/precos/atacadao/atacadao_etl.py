"""ETL dos preços do Atacadão (cesta pessoal).

extract: lojas × keywords -> um CSV por combinação e data no landing, que acumula
o histórico (``run.search_products``).
transform: todos os CSVs do landing -> atacadao_raw.csv. load: full refresh
(``write: truncate``) de ``raw_atacadao.atacadao_raw``.
"""

from pathlib import Path

import pandas as pd

from core import Etl, PipelineConfig, concat_landing, run_source, write_bronze
from pipelines.precos.atacadao.run import (
    _PRODUCTS_CONFIG,
    _STORE_CONFIG,
    search_products,
)

CONFIG_FILE = Path(__file__).parent / "atacadao_config.yml"


def extract(cfg: PipelineConfig) -> None:
    search_products(
        store_config_file=_STORE_CONFIG,
        products_config_file=_PRODUCTS_CONFIG,
        output_dir=cfg.landing_dir,
    )


def _parse_file(path: Path) -> pd.DataFrame:
    # dtype=str: o valor vai para a raw como foi coletado.
    return pd.read_csv(path, sep=";", dtype=str).assign(source_filename=path.name)


def transform(cfg: PipelineConfig) -> None:
    write_bronze(cfg, concat_landing(cfg, _parse_file, "*.csv"))


ETLS = {"precos": Etl(extract=extract, transform=transform)}

if __name__ == "__main__":
    run_source(CONFIG_FILE, ETLS)
    # uv run python -m pipelines.precos.atacadao.atacadao_etl [--steps transform,load]
