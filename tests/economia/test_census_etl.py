import io
import json

import pandas as pd
import pytest

from core import PipelineConfig
from pipelines.economia.census import census_etl
from pipelines.economia.census.census_etl import (
    build_params,
    extract_anual,
    parse_mensal,
    parse_semanal,
    parse_tabela,
    transform_tabela,
)

VARS_1998 = {
    k: {}
    for k in (
        "NAICS1997",
        "NAICS1997_TTL",
        "EMPSZES",
        "EMPSZES_TTL",
        "ESTAB",
        "ESTAB_F",
        "EMP",
        "EMP_F",
    )
}
VARS_2023 = {
    "NAICS2017": {"attributes": "NAICS2017_F,NAICS2017_LABEL,NAICS2017_F"},
    "EMPSZES": {"attributes": "EMPSZES_LABEL"},
    "LFO": {"attributes": "LFO_LABEL"},
    "ESTAB": {"attributes": "ESTAB_F"},
    "EMP": {"attributes": "EMP_F"},
}


def _csv(texto: str) -> pd.DataFrame:
    return pd.read_csv(io.StringIO(texto), dtype=str)


# --- build_params -----------------------------------------------------------


def test_params_ano_antigo_usa_ttl_e_omite_dimensao_inexistente():
    params = build_params(
        VARS_1998, ["ESTAB", "EMP"], faixa="EMPSZES", predicados={"LFO": "001"}
    )
    assert params == {
        "get": "NAICS1997,NAICS1997_TTL,EMPSZES,EMPSZES_TTL,ESTAB,ESTAB_F,EMP,EMP_F",
        "for": "us:*",
    }


def test_params_ano_recente_acha_label_e_flag_nos_attributes():
    params = build_params(
        VARS_2023, ["ESTAB", "EMP"], faixa="EMPSZES", predicados={"LFO": "001"}
    )
    assert params == {
        "get": "NAICS2017,NAICS2017_LABEL,EMPSZES,EMPSZES_LABEL,"
        "ESTAB,ESTAB_F,EMP,EMP_F",
        "for": "us:*",
        "LFO": "001",
    }


def test_params_nes_titulo_sem_versao_e_ano_sem_titulo():
    com = {"NAICS1997": {}, "NAICS_TTL": {}, "NESTAB": {}}
    sem = {"NAICS2007": {}, "NESTAB": {}}
    assert build_params(com, ["NESTAB"])["get"] == "NAICS1997,NAICS_TTL,NESTAB"
    assert build_params(sem, ["NESTAB"])["get"] == "NAICS2007,NESTAB"


def test_params_medida_ausente_levanta():
    with pytest.raises(ValueError, match="ESTAB"):
        build_params({"NAICS2017": {}}, ["ESTAB"])


# --- parse_tabela -----------------------------------------------------------


def test_parse_tabela_padroniza_colunas_e_tira_espacos():
    df = parse_tabela(
        [
            ["NAICS1997", "NAICS1997_TTL", "EMPSZES", "EMPSZES_TTL"]
            + ["ESTAB", "EMP", "EMP_F", "LFO", "us"],
            ["00    ", "Total", "001", "All establishments"]
            + ["6941822", "0", "D", "001", "00"],
        ],
        ano="1998",
    )
    assert df.to_dict("records") == [
        {
            "ano": "1998",
            "naics": "00",
            "naics_descricao": "Total",
            "naics_versao": "1997",
            "faixa_tamanho": "001",
            "faixa_tamanho_descricao": "All establishments",
            "estab": "6941822",
            "emp": "0",
            "emp_f": "D",
        }
    ]


def test_parse_tabela_bds_tira_ano_da_resposta():
    df = parse_tabela(
        [
            ["NAICS", "NAICS_LABEL", "EMPSZFI", "FIRM", "FIRM_F", "YEAR", "us"],
            ["31-33", "Manufacturing", "612", "10", None, "1978", "1"],
        ]
    )
    row = df.iloc[0]
    assert (row["ano"], row["naics"], row["faixa_tamanho"]) == ("1978", "31-33", "612")
    assert "naics_versao" not in df.columns
    assert "us" not in df.columns
    assert pd.isna(row["firm_f"])


# --- BFS --------------------------------------------------------------------


def test_parse_mensal_despivota_e_descarta_mes_nao_publicado():
    df = parse_mensal(
        _csv(
            "sa,naics_sector,series,geo,year,jan,feb,mar,apr,may,jun,jul,aug,sep,"
            "oct,nov,dec\n"
            "U,TOTAL,BA_BA,US,2026,548819,506166,1,2,3,4,5,6,7,8,402855,\n"
        )
    )
    assert len(df) == 11
    assert df.iloc[-1].to_dict() == {
        "sa": "U",
        "naics_sector": "TOTAL",
        "series": "BA_BA",
        "geo": "US",
        "ano": "2026",
        "mes": 11,
        "valor": "402855",
    }


def test_parse_semanal_despivota_com_as_datas_da_semana():
    datas = _csv(
        "Year,Week,Start date,End date\n"
        "2006,1,1/1/2006,1/7/2006\n2006,2,1/8/2006,1/14/2006\n"
    )
    df = parse_semanal(
        _csv("naics3,description,2006w01,2006w02\n111,Crop Production,410.0,\n"), datas
    )
    assert df.to_dict("records") == [
        {
            "naics": "111",
            "naics_descricao": "Crop Production",
            "nivel": 3,
            "ano": "2006",
            "semana": "1",
            "inicio_semana": "2006-01-01",
            "fim_semana": "2006-01-07",
            "valor": "410",
        }
    ]


def test_parse_semanal_sem_data_da_semana_levanta():
    datas = _csv("Year,Week,Start date,End date\n2006,1,1/1/2006,1/7/2006\n")
    with pytest.raises(ValueError, match="2006w02"):
        parse_semanal(_csv("naics2,description,2006w02\n11,Agro,1.0\n"), datas)


# --- extract/transform anual ------------------------------------------------


class FakeHttp:
    """Responde por URL; registra as URLs de dados pedidas."""

    respostas: dict = {}

    def __init__(self, *a, **k):
        self.pedidas = []

    def get_json_status(self, url, **kwargs):
        return self.respostas.get(url, (None, 404))

    def save_json(self, data, output_dir, filename):
        (output_dir / filename).write_text(json.dumps(data))


def _cfg(tmp_path) -> PipelineConfig:
    return PipelineConfig(
        landing_dir=tmp_path,
        bronze_dir=tmp_path,
        url_base="http://x/{ano}/cbp",
        landing_file="cbp_{ano}.json",
        bronze_file="cbp.csv",
        options={"primeiro_ano": 2021, "medidas": ["ESTAB"], "workers": 1},
    )


@pytest.fixture
def http(monkeypatch):
    monkeypatch.setenv("CENSUS_API_KEY", "k")
    monkeypatch.setattr(census_etl, "HttpClient", FakeHttp)
    monkeypatch.setattr(census_etl, "_ano_corrente", lambda: 2025)
    FakeHttp.respostas = {}
    return FakeHttp


VARS = ({"variables": {"NAICS2017": {}, "ESTAB": {}}}, 200)
DADOS = ([["NAICS2017", "ESTAB", "us"], ["00", "5", "1"]], 200)


def test_extract_baixa_so_o_que_falta_e_ignora_ano_nao_publicado(tmp_path, http):
    (tmp_path / "cbp_2021.json").write_text("intocado")
    http.respostas = {
        "http://x/2022/cbp/variables.json": VARS,
        "http://x/2022/cbp": DADOS,
        # 2023: metadados publicados antes dos dados (204 sem corpo)
        "http://x/2023/cbp/variables.json": VARS,
        "http://x/2023/cbp": (None, 204),
    }
    extract_anual(_cfg(tmp_path))
    assert sorted(p.name for p in tmp_path.glob("*.json")) == [
        "cbp_2021.json",
        "cbp_2022.json",
    ]
    assert (tmp_path / "cbp_2021.json").read_text() == "intocado"


def test_extract_com_chave_invalida_levanta(tmp_path, http):
    # chave inválida: 200 com HTML, que o HttpClient devolve como (None, 200)
    http.respostas = {
        "http://x/2022/cbp/variables.json": VARS,
        "http://x/2022/cbp": (None, 200),
    }
    with pytest.raises(RuntimeError):
        extract_anual(_cfg(tmp_path))


def test_transform_junta_os_anos_mesmo_sem_descricao(tmp_path):
    (tmp_path / "cbp_2007.json").write_text(
        json.dumps([["NAICS2002", "NAICS_TTL", "NESTAB"], ["00", "Total", "1"]])
    )
    (tmp_path / "cbp_2008.json").write_text(
        json.dumps([["NAICS2007", "NESTAB"], ["00", "2"]])
    )
    cfg = _cfg(tmp_path)
    transform_tabela(cfg)
    df = pd.read_csv(tmp_path / "cbp.csv", sep=";", dtype=str)
    assert list(df["ano"]) == ["2007", "2008"]
    assert list(df["naics"]) == ["00", "00"]
    assert list(df["nestab"]) == ["1", "2"]
    assert pd.isna(df["naics_descricao"][1])
