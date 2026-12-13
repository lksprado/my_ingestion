"""ETL das receitas de campanha do TSE -> ``raw_tse.receitas_*``.

O landing (arquivos já extraídos dos zips do TSE, em partições ``ano=``/``conjunto=``)
é alimentado por fora; cada entidade junta, numa tabela, os arquivos de todos os anos
listados em ``options.arquivos``. O layout muda por época: a tabela fica larga (união
das colunas por nome) e a unificação é do dbt.
"""

import logging
import re
from functools import partial
from pathlib import Path

import pandas as pd

from core import Etl, PipelineConfig, run_source, write_bronze_streaming
from core.text import sanitize_columns

logger = logging.getLogger(__name__)
CONFIG_FILE = Path(__file__).parent / "tse_config.yml"

# Cabeçalhos de 2004-2008 que são a expressão SQL que gerou a coluna. Sem renomear,
# o DECODE passa de 63 caracteres (limite de nome no Postgres).
_RTRIM = re.compile(r"^RTRIM\(LTRIM\(\w+\.(\w+)\)\)$", re.IGNORECASE)
_DECODE = re.compile(r"^DECODE\(\w+\.(\w+),", re.IGNORECASE)

LINHAGEM = ("ano", "conjunto", "arquivo")


def _particao(rel: Path, chave: str) -> str | None:
    """Valor da partição Hive ``chave=valor`` no caminho, ou ``None``."""
    for parte in rel.parts:
        if parte.startswith(f"{chave}="):
            return parte.split("=", 1)[1]
    return None


def renomear_cabecalho(col: str) -> str:
    """``RTRIM(LTRIM(DR.X))`` -> ``X_TRIM``; ``DECODE(REC.X,...)`` -> ``X_DECODE``."""
    if m := _RTRIM.match(col):
        return f"{m.group(1)}_TRIM"
    if m := _DECODE.match(col):
        return f"{m.group(1)}_DECODE"
    return col


def arquivos(cfg: PipelineConfig) -> list[Path]:
    """Arquivos de ``options.arquivos``, do ano mais novo ao mais antigo.

    Glob sem nenhum arquivo levanta: é layout que mudou ou arquivo removido do lake.
    O ano mais novo primeiro faz o cabeçalho do streaming começar pelo esquema atual.
    """
    encontrados: set[Path] = set()
    for padrao in cfg.options["arquivos"]:
        casados = [p for p in cfg.landing_dir.glob(padrao) if p.is_file()]
        if not casados:
            raise FileNotFoundError(
                f"Nenhum arquivo para {padrao!r} em {cfg.landing_dir}"
            )
        encontrados.update(casados)

    def chave(p: Path) -> tuple[int, str]:
        ano = _particao(p.relative_to(cfg.landing_dir), "ano")
        return (int(ano) if ano and ano.isdigit() else 0, str(p))

    return sorted(encontrados, key=chave, reverse=True)


def parse_receitas(path: Path, landing_dir: Path) -> pd.DataFrame | None:
    """Um arquivo de receitas (Latin-1, ``;``) -> DataFrame só de texto, com linhagem.

    Valores sem espaços nas pontas (2010 tem linhas completadas com espaços); vazio
    vira nulo. Acrescenta ``ano`` e ``conjunto`` (partições do caminho) e ``arquivo``
    (caminho relativo ao landing).
    """
    df = pd.read_csv(
        path,
        sep=";",
        encoding="latin-1",
        dtype="string[pyarrow]",
        keep_default_na=False,
        na_values=[""],
    )
    if df.empty:
        return None
    df = sanitize_columns(df.rename(columns=renomear_cabecalho))
    duplicadas = sorted({c for c in df.columns if list(df.columns).count(c) > 1})
    if duplicadas:
        raise ValueError(f"{path.name}: colunas repetidas após sanitizar {duplicadas}")
    conflito = set(LINHAGEM) & set(df.columns)
    if conflito:
        raise ValueError(f"{path.name}: colunas de linhagem já existem {conflito}")

    for col in df.columns:
        df[col] = df[col].str.strip().replace("", pd.NA)

    rel = path.relative_to(landing_dir)
    df["ano"] = _particao(rel, "ano")
    df["conjunto"] = _particao(rel, "conjunto")
    df["arquivo"] = rel.as_posix()
    logger.info(f"📄 {rel}: {len(df)} linha(s)")
    return df


def transform(cfg: PipelineConfig) -> None:
    """Junta os arquivos da entidade no bronze, um por vez."""
    write_bronze_streaming(
        cfg, arquivos(cfg), partial(parse_receitas, landing_dir=cfg.landing_dir)
    )


ETLS = {  # extract padrão (no-op: sem base_url); load padrão (TRUNCATE + COPY)
    "receitas_candidatos": Etl(transform=transform),
    "receitas_comites": Etl(transform=transform),
    "receitas_partidos": Etl(transform=transform),
    "receitas_doador_originario": Etl(transform=transform),
}

if __name__ == "__main__":
    run_source(CONFIG_FILE, ETLS)
    # uv run python -m pipelines.eleicoes.tse.tse_etl [entidade ...] [--steps ...]
