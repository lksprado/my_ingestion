from functools import partial
from pathlib import Path

import pandas as pd
import pytest

from core import PipelineConfig
from pipelines.esportes.nhl import nhl_etl

PARAMS = {
    nhl_etl.params_agenda: ["team_id", "season_id"],
    nhl_etl.params_jogos: ["game_id"],
    nhl_etl.params_times: ["team_id", "season_id", "game_type_id"],
    nhl_etl.params_jogadores: ["player_id"],
    nhl_etl.params_jogadores_temporada: ["player_id", "season_id", "game_type_id"],
}


def _cfg_raw(**kwargs) -> PipelineConfig:
    return PipelineConfig(
        landing_dir=".",
        db_schema="raw_nhl",
        db_table="nhl_raw_all_games_details",
        options={"control_table": "nhl_ingestion_control"},
        criar_dirs=False,
        **kwargs,
    )


class FakePg:
    """``PostgresClient`` que guarda o SQL e devolve um DataFrame fixo."""

    sql: str = ""

    def __init__(self, *a, **k): ...

    def read_sql(self, sql):
        FakePg.sql = sql
        return pd.DataFrame(
            {c: [1] for c in ("game_id", "player_id", "season_id", "game_type_id")}
            | {"team_id": ["TOR"]}
        )


@pytest.fixture
def fake_pg(monkeypatch):
    monkeypatch.setattr(nhl_etl, "PostgresClient", FakePg)
    return FakePg


SQL_PARAMS = {
    fn: cols for fn, cols in PARAMS.items() if fn is not nhl_etl.params_agenda
}


@pytest.mark.parametrize("fn,columns", SQL_PARAMS.items())
def test_params_devolvem_as_colunas_da_url(fake_pg, fn, columns):
    rows = fn(_cfg_raw())
    assert list(rows[0]) == columns


class FakeHttpTimes:
    """``HttpClient`` que devolve os times de ``team/summary`` por temporada."""

    respostas: dict = {}
    pedidos: list = []

    def __init__(self, *a, **k): ...

    def get_json(self, url, params=None):
        season = int(params["cayenneExp"].removeprefix("seasonId="))
        FakeHttpTimes.pedidos.append(season)
        return FakeHttpTimes.respostas.get(season)


def _fake_agenda(monkeypatch, respostas, temporadas=(20262027, 20252026)):
    def query(sql, columns):
        if "triCode" in sql:
            return [
                {"nhl_team_id": 10, "team_id": "TOR"},
                {"nhl_team_id": 8, "team_id": "MTL"},
                {"nhl_team_id": 70, "team_id": "TBD"},
            ]
        assert "LIMIT 2" in sql
        return [{"season_id": t} for t in temporadas]

    FakeHttpTimes.respostas = respostas
    FakeHttpTimes.pedidos = []
    monkeypatch.setattr(nhl_etl, "_query", query)
    monkeypatch.setattr(nhl_etl, "HttpClient", FakeHttpTimes)


def _times(*ids):
    return {"data": [{"teamId": i} for i in ids]}


def test_params_agenda_traduz_id_para_sigla_nas_duas_temporadas(monkeypatch):
    _fake_agenda(monkeypatch, {20262027: _times(10, 8, 70), 20252026: _times(10)})
    assert nhl_etl.params_agenda(_cfg_raw()) == [
        {"team_id": "MTL", "season_id": 20262027},
        {"team_id": "TOR", "season_id": 20262027},
        {"team_id": "TOR", "season_id": 20252026},
    ]


def test_params_agenda_pula_time_sem_sigla_e_temporada_sem_resposta(monkeypatch):
    _fake_agenda(monkeypatch, {20262027: _times(10, 99)})  # 20252026 -> None
    assert nhl_etl.params_agenda(_cfg_raw()) == [
        {"team_id": "TOR", "season_id": 20262027}
    ]


def test_params_agenda_aceita_season_id_para_backfill(monkeypatch):
    _fake_agenda(monkeypatch, {19901991: _times(8)})
    cfg = _cfg_raw()
    cfg.options["season_id"] = "19901991"
    assert nhl_etl.params_agenda(cfg) == [{"team_id": "MTL", "season_id": 19901991}]
    assert FakeHttpTimes.pedidos == [19901991]


def test_params_consultam_o_schema_e_a_tabela_da_carga(fake_pg):
    nhl_etl.params_jogos(_cfg_raw())
    sql = fake_pg.sql
    assert "raw_nhl.nhl_raw_all_games_schedule" in sql
    assert "raw_nhl.nhl_ingestion_control" in sql
    assert "table_name = 'nhl_raw_all_games_details'" in sql
    # nenhuma referência a objeto do dbt
    assert "staging" not in sql and "vw_stg_" not in sql


def test_params_jogos_usa_a_temporada_atual_por_default(fake_pg):
    nhl_etl.params_jogos(_cfg_raw())
    assert "MAX(payload::INT) FROM raw_nhl.nhl_raw_all_seasons_id" in fake_pg.sql


def test_params_jogos_aceita_season_id_para_backfill(fake_pg):
    cfg = _cfg_raw()
    cfg.options["season_id"] = 20252026
    nhl_etl.params_jogos(cfg)
    assert "(payload ->> 'season')::INT = 20252026" in fake_pg.sql
    assert "nhl_raw_all_seasons_id" not in fake_pg.sql


def test_params_jogos_recusa_season_id_nao_numerico(fake_pg):
    cfg = _cfg_raw()
    cfg.options["season_id"] = "2025; DROP TABLE x"
    with pytest.raises(ValueError):
        nhl_etl.params_jogos(cfg)


def test_params_rejeitam_schema_fora_da_raw(fake_pg):
    cfg = PipelineConfig(landing_dir=".", db_schema="staging_nhl", criar_dirs=False)
    with pytest.raises(ValueError):
        nhl_etl.params_jogos(cfg)


def test_extract_groups_by_season_and_formats_templates(monkeypatch, tmp_path):
    calls = []

    class FakeHttp:
        def __init__(self, *a, **k): ...

        def fetch_and_save_many(self, tasks, output_dir, workers=1):
            calls.append((Path(output_dir), tasks, workers))
            return 0

    rows = [
        {"player_id": 1, "season_id": 2024},
        {"player_id": 2, "season_id": 2025},
        {"player_id": 3, "season_id": 2025},
    ]
    monkeypatch.setattr(nhl_etl, "HttpClient", FakeHttp)

    cfg = PipelineConfig(
        landing_dir=tmp_path,
        url_base="https://api/{player_id}/{season_id}",
        landing_file="{player_id}_{season_id}.json",
        options={"season_subdir": True, "workers": 4},
        criar_dirs=False,
    )
    nhl_etl.extract_dynamic(cfg, params=lambda cfg: rows)

    by_dir = {c[0].name: c for c in calls}
    assert set(by_dir) == {"2024", "2025"}
    assert by_dir["2025"][1] == [
        ("https://api/2/2025", "2_2025.json"),
        ("https://api/3/2025", "3_2025.json"),
    ]
    assert by_dir["2025"][2] == 4


def test_extract_pula_arquivo_ja_no_landing(monkeypatch, tmp_path):
    calls = []

    class FakeHttp:
        def __init__(self, *a, **k): ...

        def fetch_and_save_many(self, tasks, output_dir, workers=1):
            calls.append(tasks)
            return 0

    monkeypatch.setattr(nhl_etl, "HttpClient", FakeHttp)
    (tmp_path / "raw_1.json").write_text("{}")

    cfg = PipelineConfig(
        landing_dir=tmp_path,
        url_base="https://api/{game_id}",
        landing_file="raw_{game_id}.json",
        options={"skip_existing": True},
        criar_dirs=False,
    )
    nhl_etl.extract_dynamic(cfg, params=lambda cfg: [{"game_id": 1}, {"game_id": 2}])

    assert calls == [[("https://api/2", "raw_2.json")]]


def test_extract_falha_se_nenhum_arquivo_vem(monkeypatch, tmp_path):
    class FakeHttp:
        def __init__(self, *a, **k): ...

        def fetch_and_save_many(self, tasks, output_dir, workers=1):
            return len(tasks)

    monkeypatch.setattr(nhl_etl, "HttpClient", FakeHttp)
    cfg = PipelineConfig(
        landing_dir=tmp_path,
        url_base="https://api/{game_id}",
        landing_file="raw_{game_id}.json",
        criar_dirs=False,
    )
    with pytest.raises(RuntimeError, match="nenhum sucesso"):
        nhl_etl.extract_dynamic(cfg, params=lambda cfg: [{"game_id": 1}])


def test_extract_sem_nada_pendente_nao_chama_a_api(monkeypatch, tmp_path):
    def boom(*a, **k):
        raise AssertionError("não deveria instanciar o HttpClient")

    monkeypatch.setattr(nhl_etl, "HttpClient", boom)
    (tmp_path / "raw_1.json").write_text("{}")

    cfg = PipelineConfig(
        landing_dir=tmp_path,
        url_base="https://api/{game_id}",
        landing_file="raw_{game_id}.json",
        options={"skip_existing": True},
        criar_dirs=False,
    )
    nhl_etl.extract_dynamic(cfg, params=lambda cfg: [{"game_id": 1}])


def test_latest_season_files(tmp_path):
    for season in ("20232024", "20242025"):
        d = tmp_path / season
        d.mkdir()
        (d / f"1_{season}_2.json").write_text("{}")
    cfg = PipelineConfig(
        landing_dir=tmp_path,
        landing_file="{player_id}_{season_id}_{game_type_id}.json",
        options={"season_subdir": True, "file_pattern": "*_*_*.json"},
        criar_dirs=False,
    )
    assert [f.name for f in nhl_etl.latest_season_files(cfg)] == ["1_20242025_2.json"]


def test_etls_match_yaml_options():
    """URL com placeholder => extract_dynamic com params_*; season_subdir => load."""
    for source, etl in nhl_etl.ETLS.items():
        cfg = PipelineConfig.from_yaml(nhl_etl.CONFIG_FILE, source, criar_dirs=False)
        dynamic = "{" in cfg.url_base
        if dynamic:
            assert isinstance(etl.extract, partial), source
            assert etl.extract.func is nhl_etl.extract_dynamic, source
            assert etl.extract.keywords["params"] in PARAMS, source
        else:
            assert etl.extract is None, source
        assert etl.transform is None, source
        season = bool(cfg.options.get("season_subdir"))
        assert (etl.load is nhl_etl.load_latest_season) is season, source
        # skip_existing só faz sentido onde a carga é incremental
        if cfg.options.get("skip_existing"):
            assert cfg.options.get("overwrite") is False, source


@pytest.mark.integration
@pytest.mark.parametrize("fn,columns", PARAMS.items())
def test_params_rodam_no_postgres(fn, columns):
    """As consultas são SQL válido contra a raw do ambiente."""
    cfg = PipelineConfig.from_yaml(
        nhl_etl.CONFIG_FILE, "games_details", criar_dirs=False
    )
    rows = fn(cfg)
    assert all(set(r) == set(columns) for r in rows)
