"""ETL do U.S. Census Bureau: empresas por atividade (NAICS) -> ``raw_census.*``.

cbp e nes guardam um JSON por ano e só baixam os anos que faltam; bds, bfs_mensal
e bfs_semanal são baixadas inteiras a cada execução, porque a origem revisa a série.
Toda carga é full refresh a partir do landing.
"""

import json
import logging
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path

import pandas as pd
from pydantic_settings import SettingsConfigDict

from core import (
    Etl,
    HttpClient,
    PipelineConfig,
    ensure_some_success,
    run_source,
    write_bronze,
    write_bronze_streaming,
)
from settings import SourceSettings

logger = logging.getLogger(__name__)
CONFIG_FILE = Path(__file__).parent / "census_config.yml"

_NAICS = re.compile(r"NAICS(\d{4})?")
_NAICS_TITULO = re.compile(r"NAICS\d*_(TTL|LABEL)")
_FAIXA = re.compile(r"EMPSZ(ES|FI)")
_FAIXA_TITULO = re.compile(r"EMPSZ(ES|FI)_(TTL|LABEL)")
# Geografia (sempre EUA) e dimensões fixadas no total: constantes, sem informação.
_CONSTANTES = ["us", "LFO", "RCPSZES"]
_MESES = [
    *("jan", "feb", "mar", "apr", "may", "jun"),
    *("jul", "aug", "sep", "oct", "nov", "dec"),
]


class CensusSettings(SourceSettings):
    """Chave da Census Data API."""

    model_config = SettingsConfigDict(env_prefix="CENSUS_")

    api_key: str


def _ano_corrente() -> int:
    return date.today().year


# --- Census Data API (cbp, nes, bds) ------------------------------------------


def build_params(
    variaveis: dict,
    medidas: list[str],
    faixa: str | None = None,
    predicados: dict | None = None,
) -> dict:
    """Parâmetros da consulta, a partir do ``variables.json`` do dataset.

    O nome das variáveis muda com o ano: a do NAICS leva a versão
    (``NAICS1997`` ... ``NAICS2022``), e o título e a marca de supressão ora são
    variáveis próprias (``_TTL``, ``_F``), ora atributos de outra (``_LABEL``, ``_F``).
    """

    def existe(nome: str, pai: str) -> bool:
        atributos = variaveis.get(pai, {}).get("attributes") or ""
        return nome in variaveis or nome in atributos.split(",")

    def com_titulo(var: str, *outros: str) -> list[str]:
        for titulo in (f"{var}_TTL", *outros, f"{var}_LABEL"):
            if existe(titulo, var):
                return [var, titulo]
        return [var]

    naics = max((v for v in variaveis if _NAICS.fullmatch(v)), default=None)
    ausentes = [m for m in medidas if m not in variaveis]
    if naics is None or ausentes:
        raise ValueError(f"Variáveis ausentes na API: {ausentes or 'NAICS'}")

    campos = com_titulo(naics, "NAICS_TTL")
    if faixa:
        campos += com_titulo(faixa)
    for medida in medidas:
        campos.append(medida)
        if existe(f"{medida}_F", medida):
            campos.append(f"{medida}_F")
    filtros = {k: v for k, v in (predicados or {}).items() if k in variaveis}
    return {"get": ",".join(campos), "for": "us:*", **filtros}


def _baixar(
    http: HttpClient, cfg: PipelineConfig, url: str, arquivo: str, api_key: str
) -> bool | None:
    """Baixa uma consulta para o landing. ``None``: ainda não publicada."""
    meta, status = http.get_json_status(f"{url}/variables.json")
    if status == 404:
        logger.info(f"{arquivo}: ainda não publicado.")
        return None
    if meta is None:
        return False
    params = build_params(
        meta["variables"],
        cfg.options["medidas"],
        cfg.options.get("faixa"),
        cfg.options.get("predicados"),
    )
    dados, status = http.get_json_status(url, params={**params, "key": api_key})
    if status == 204:
        logger.warning(f"⚠️ {arquivo}: metadados publicados, mas ainda sem dados.")
        return None
    if dados is None:
        # Chave ausente ou inválida não dá 401/403: volta 200 com uma página HTML.
        logger.error(f"❌ {arquivo}: sem dados (status {status}); CENSUS_API_KEY vale?")
        return False
    http.save_json(dados, cfg.landing_dir, arquivo)
    return True


def extract_anual(cfg: PipelineConfig) -> None:
    """Um JSON por ano; só os anos sem arquivo no landing."""
    arquivos = {
        ano: cfg.landing_file.format(ano=ano)
        for ano in range(cfg.options["primeiro_ano"], _ano_corrente())
    }
    faltam = {
        ano: nome
        for ano, nome in arquivos.items()
        if not (cfg.landing_dir / nome).exists()
    }
    if not faltam:
        logger.info("Nenhum ano faltando.")
        return
    api_key = CensusSettings.carregar().api_key
    http = HttpClient(logger, retries=3, timeout=120)

    def baixar(item: tuple[int, str]) -> bool | None:
        ano, nome = item
        return _baixar(http, cfg, cfg.url_base.format(ano=ano), nome, api_key)

    with ThreadPoolExecutor(cfg.options.get("workers", 1)) as pool:
        resultados = [r for r in pool.map(baixar, faltam.items()) if r is not None]
    ensure_some_success(len(resultados), resultados.count(False), "ano(s)", log=logger)


def extract_serie(cfg: PipelineConfig) -> None:
    """A série inteira numa consulta só."""
    api_key = CensusSettings.carregar().api_key
    http = HttpClient(logger, retries=3, timeout=180)
    if not _baixar(http, cfg, cfg.url_base, cfg.landing_file, api_key):
        raise RuntimeError(f"Extract sem dados: {cfg.landing_file}")


def parse_tabela(linhas: list[list], ano: str | None = None) -> pd.DataFrame:
    """Resposta da API (a 1ª linha é o cabeçalho) com os mesmos nomes em todo ano.

    ``ano`` é o do dataset; sem ele, vale a coluna ``YEAR`` da resposta.
    """
    df = pd.DataFrame(linhas[1:], columns=linhas[0])
    naics = next(c for c in df.columns if _NAICS.fullmatch(c))
    versao = _NAICS.fullmatch(naics).group(1)

    nomes = {naics: "naics", "YEAR": "ano"}
    for col in df.columns:
        if _NAICS_TITULO.fullmatch(col):
            nomes[col] = "naics_descricao"
        elif _FAIXA.fullmatch(col):
            nomes[col] = "faixa_tamanho"
        elif _FAIXA_TITULO.fullmatch(col):
            nomes[col] = "faixa_tamanho_descricao"
    df = df.drop(columns=_CONSTANTES, errors="ignore").rename(columns=nomes)
    df.columns = [c.lower() for c in df.columns]
    # Anos antigos completam os códigos com espaços ("00    ").
    df = df.apply(lambda s: s.str.strip())

    if ano is not None:
        df["ano"] = ano
    if versao:
        df["naics_versao"] = versao
    chaves = ["ano", "naics", "naics_descricao", "naics_versao"]
    chaves += ["faixa_tamanho", "faixa_tamanho_descricao"]
    chaves = [c for c in chaves if c in df.columns]
    return df[chaves + [c for c in df.columns if c not in chaves]]


def _parse_arquivo(path: Path) -> pd.DataFrame:
    ano = re.search(r"_(\d{4})$", path.stem)
    with open(path, encoding="utf-8") as fp:
        return parse_tabela(json.load(fp), ano=ano.group(1) if ano else None)


def transform_tabela(cfg: PipelineConfig) -> None:
    write_bronze_streaming(cfg, sorted(cfg.landing_dir.glob("*.json")), _parse_arquivo)


# --- BFS (CSVs públicos) --------------------------------------------------------


def extract_bfs(cfg: PipelineConfig) -> None:
    http = HttpClient(logger, retries=3, timeout=120)
    arquivos = cfg.options["arquivos"]
    falhas = 0
    for nome in arquivos:
        texto = http.get_text(cfg.url_base.format(arquivo=nome))
        if texto is None or texto.lstrip().startswith("<"):
            logger.error(f"❌ {nome}: resposta vazia ou HTML no lugar do CSV.")
            falhas += 1
            continue
        destino = cfg.landing_dir / cfg.landing_file.format(arquivo=nome)
        destino.write_text(texto, encoding="utf-8")
    ensure_some_success(len(arquivos), falhas, "arquivo(s)", log=logger)


def _ler_csv(cfg: PipelineConfig, nome: str) -> pd.DataFrame:
    return pd.read_csv(
        cfg.landing_dir / cfg.landing_file.format(arquivo=nome), dtype=str
    )


def parse_mensal(df: pd.DataFrame) -> pd.DataFrame:
    """Uma coluna por mês -> uma linha por mês; mês não publicado sai."""
    df = df.rename(columns={"year": "ano"}).melt(
        id_vars=["sa", "naics_sector", "series", "geo", "ano"],
        value_vars=_MESES,
        var_name="mes",
        value_name="valor",
    )
    df["mes"] = df["mes"].map({m: i for i, m in enumerate(_MESES, start=1)})
    return df.dropna(subset=["valor"]).reset_index(drop=True)


def parse_semanal(df: pd.DataFrame, datas: pd.DataFrame) -> pd.DataFrame:
    """Uma coluna por semana (``2006w01``) -> uma linha, com o início e o fim dela.

    A semana é a do calendário da BFS, não a ISO; ``datas`` é o ``date_table`` dela.
    """
    codigo = df.columns[0]  # naics2 ou naics3
    df = df.melt(
        id_vars=[codigo, "description"], var_name="periodo", value_name="valor"
    ).dropna(subset=["valor"])
    partes = df["periodo"].str.extract(r"^(\d{4})w(\d{2})$")
    df["ano"], df["semana"] = partes[0], partes[1].str.lstrip("0")

    inicio, fim = (
        pd.to_datetime(datas[c], format="%m/%d/%Y").dt.strftime("%Y-%m-%d")
        for c in ("Start date", "End date")
    )
    calendario = pd.DataFrame(
        {
            "ano": datas["Year"],
            "semana": datas["Week"],
            "inicio_semana": inicio,
            "fim_semana": fim,
        }
    )
    df = df.merge(calendario, on=["ano", "semana"], how="left", validate="m:1")
    sem_data = sorted(df.loc[df["inicio_semana"].isna(), "periodo"].unique())
    if sem_data:
        raise ValueError(f"Semana(s) fora do date_table: {sem_data}")

    df["nivel"] = int(codigo.removeprefix("naics"))
    df["valor"] = df["valor"].str.removesuffix(".0")
    df = df.rename(columns={codigo: "naics", "description": "naics_descricao"})
    return df[
        ["naics", "naics_descricao", "nivel", "ano", "semana"]
        + ["inicio_semana", "fim_semana", "valor"]
    ]


def transform_mensal(cfg: PipelineConfig) -> None:
    write_bronze(cfg, parse_mensal(_ler_csv(cfg, "bfs_monthly")))


def transform_semanal(cfg: PipelineConfig) -> None:
    datas = _ler_csv(cfg, "date_table")
    frames = [parse_semanal(_ler_csv(cfg, n), datas) for n in ("naics2", "naics3")]
    write_bronze(cfg, pd.concat(frames, ignore_index=True))


ETLS = {
    "cbp": Etl(extract=extract_anual, transform=transform_tabela),
    "nes": Etl(extract=extract_anual, transform=transform_tabela),
    "bds": Etl(extract=extract_serie, transform=transform_tabela),
    "bfs_mensal": Etl(extract=extract_bfs, transform=transform_mensal),
    "bfs_semanal": Etl(extract=extract_bfs, transform=transform_semanal),
}

if __name__ == "__main__":
    run_source(CONFIG_FILE, ETLS)
    # uv run python -m pipelines.economia.census.census_etl [entidade ...]
    #   [--steps transform,load]
