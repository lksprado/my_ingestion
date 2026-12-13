from pathlib import Path

import pandas as pd
import pytest

from core import PipelineConfig
from pipelines.eleicoes.tse import tse_etl


def _latin1(path: Path, texto: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(texto.encode("latin-1"))
    return path


def _cfg(tmp_path: Path, padroes: list[str]) -> PipelineConfig:
    return PipelineConfig(
        landing_dir=tmp_path,
        bronze_dir=tmp_path / "bronze",
        bronze_file="b.csv",
        options={"arquivos": padroes},
        criar_dirs=False,
    )


def test_parse_receitas_texto_linhagem_e_nulos(tmp_path):
    p = _latin1(
        tmp_path / "prestacao_contas/ano=2012/conjunto=final/receitas.txt",
        '"CPF/CNPJ do doador";"Nome do doador";"Município";"Valor receita"\r\n'
        '"00123456000199";"CONSTRUÇÕES LTDA";"";"1000,50"   \r\n'
        '"007";"  JOÃO  ";"SÃO PAULO";"10"\r\n',
    )
    df = tse_etl.parse_receitas(p, tmp_path)
    assert list(df.columns) == [
        "cpf_cnpj_do_doador",
        "nome_do_doador",
        "municipio",
        "valor_receita",
        "ano",
        "conjunto",
        "arquivo",
    ]
    assert df["cpf_cnpj_do_doador"].tolist() == ["00123456000199", "007"]
    assert df["nome_do_doador"].tolist() == ["CONSTRUÇÕES LTDA", "JOÃO"]
    assert pd.isna(df["municipio"].iloc[0])
    assert df["valor_receita"].tolist() == ["1000,50", "10"]
    assert df["ano"].unique().tolist() == ["2012"]
    assert df["conjunto"].unique().tolist() == ["final"]
    assert df["arquivo"].iloc[0] == (
        "prestacao_contas/ano=2012/conjunto=final/receitas.txt"
    )


def test_parse_receitas_renomeia_cabecalho_sql(tmp_path):
    p = _latin1(
        tmp_path / "ano=2004/conjunto=x/r.csv",
        '"RTRIM(LTRIM(DR.DS_TITULO))";"CD_TITULO";'
        "\"DECODE(REC.TP_RECURSO,0,'EMESPÉCIE',1,'CHEQUE')\";\"TP_RECURSO\"\n"
        '"a";"1";"CHEQUE";"1"\n',
    )
    df = tse_etl.parse_receitas(p, tmp_path)
    assert list(df.columns)[:4] == [
        "ds_titulo_trim",
        "cd_titulo",
        "tp_recurso_decode",
        "tp_recurso",
    ]


def test_parse_receitas_coluna_repetida_levanta(tmp_path):
    p = _latin1(tmp_path / "ano=2010/r.txt", '"Número UE";"Numero UE"\n"1";"2"\n')
    with pytest.raises(ValueError, match="repetidas"):
        tse_etl.parse_receitas(p, tmp_path)


def test_parse_receitas_so_cabecalho_devolve_none(tmp_path):
    p = _latin1(tmp_path / "ano=2016/r.txt", '"A";"B"\n')
    assert tse_etl.parse_receitas(p, tmp_path) is None


def test_arquivos_ordena_do_mais_novo_e_sem_repetir(tmp_path):
    for ano in (2010, 2024, 2018):
        _latin1(tmp_path / f"ano={ano}/conjunto=c/r_{ano}.csv", "A\n1\n")
    cfg = _cfg(tmp_path, ["ano=*/conjunto=c/*.csv", "ano=2018/conjunto=c/*.csv"])
    nomes = [p.name for p in tse_etl.arquivos(cfg)]
    assert nomes == ["r_2024.csv", "r_2018.csv", "r_2010.csv"]


def test_arquivos_glob_sem_match_levanta(tmp_path):
    _latin1(tmp_path / "ano=2010/r.csv", "A\n1\n")
    cfg = _cfg(tmp_path, ["ano=2010/*.csv", "ano=2099/*.csv"])
    with pytest.raises(FileNotFoundError, match="2099"):
        tse_etl.arquivos(cfg)


def test_etls_batem_com_yaml():
    from core import load_yaml

    assert list(load_yaml(tse_etl.CONFIG_FILE)["sources"]) == list(tse_etl.ETLS)
