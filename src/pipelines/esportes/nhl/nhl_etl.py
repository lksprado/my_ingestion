"""ETL da NHL (APIs públicas) -> tabelas JSONB ``raw_nhl.nhl_raw_*``.

Sem transform: os JSONs do landing vão direto para JSONB (``load: jsonb``) e a
normalização acontece no dbt. Estáticos usam o extract padrão da core (uma
requisição a ``base_url``); dinâmicos descobrem **quais IDs requisitar** com uma
consulta na própria raw (``params_*``) e requisitam ``base_url.format(**linha)``.

Nada de dbt no caminho: as consultas de parâmetro leem o schema da carga
(``PostgresClient()``, sem ``models_target``) — as tabelas ``nhl_raw_*`` e a de
controle ``nhl_ingestion_control``, que registra cada arquivo já ingerido.

Ordem: ``seasons`` e ``teams`` -> ``games_schedule`` (agenda, base dos IDs dos
jogos) -> os seis dinâmicos. ``teams`` dá a sigla que as URLs de agenda e de
``club_stats`` esperam.

A agenda vem do api-web (``club-schedule-season``) porque o endpoint de jogos da
API de stats (``/stats/rest/en/game``) passou a recusar listagens: só aceita
``cayenneExp=id=<game_id>``.
"""

import logging
from collections.abc import Callable
from functools import partial
from pathlib import Path

from core import (
    Etl,
    HttpClient,
    JsonbLoader,
    PipelineConfig,
    PostgresClient,
    ensure_some_success,
    run_source,
    validate_raw_schema,
)

logger = logging.getLogger(__name__)
CONFIG_FILE = Path(__file__).parent / "nhl_config.yml"

# Tabelas da raw consultadas para montar os parâmetros (nomes fixos da fonte).
T_SEASONS = "nhl_raw_all_seasons_id"
T_TEAMS = "nhl_raw_all_teams_id"
T_GAMES_SCHEDULE = "nhl_raw_all_games_schedule"
T_CLUB_STATS = "nhl_raw_all_club_stats"

# Jogo que consta da agenda oficial (OK) e já encerrado oficialmente (OFF). FINAL
# (acabou, súmula ainda não oficializada) fica de fora: os dinâmicos não rebaixam
# arquivo já salvo (skip_existing), então um boxscore provisório ficaria para sempre.
AGENDADO = "payload ->> 'gameScheduleState' = 'OK'"
REALIZADO = "payload ->> 'gameState' = 'OFF'"

# Times que jogaram numa temporada (o ``teamId`` numérico; a sigla vem de teams).
URL_TIMES_DA_TEMPORADA = "https://api.nhle.com/stats/rest/en/team/summary"
ID_PLACEHOLDER = 70  # "time" placeholder da NHL, fora de tudo como no staging


# ------------------------- consultas de parâmetros -------------------------


def _schema(cfg: PipelineConfig) -> str:
    """Schema da raw, validado antes de ser interpolado no SQL."""
    return validate_raw_schema(cfg.db_schema)


def _query(sql: str, columns: list[str]) -> list[dict]:
    """Executa ``sql`` no banco da carga e devolve as linhas como dicts."""
    rows = PostgresClient(log=logger).read_sql(sql)[columns].to_dict(orient="records")
    logger.info(f"🔎 {len(rows)} parâmetro(s) a requisitar")
    return rows


def _temporada(cfg: PipelineConfig, schema: str) -> str:
    """Expressão SQL da temporada: ``options.season_id`` ou a atual."""
    season = cfg.options.get("season_id")
    if season is None:
        return f"(SELECT MAX(payload::INT) FROM {schema}.{T_SEASONS})"
    return str(int(season))  # int(): o valor vai interpolado no SQL


def _temporadas_agenda(cfg: PipelineConfig, schema: str) -> list[int]:
    """``options.season_id`` ou as duas temporadas mais recentes.

    Duas porque o endpoint de seasons publica a temporada seguinte meses antes
    do primeiro jogo: com só a maior, a agenda da que está acabando (playoffs)
    pararia de atualizar.
    """
    season = cfg.options.get("season_id")
    if season is not None:
        return [int(season)]  # int(): o valor vai interpolado no SQL
    sql = f"""
    SELECT DISTINCT payload::INT AS season_id
    FROM {schema}.{T_SEASONS}
    ORDER BY season_id DESC
    LIMIT 2
    """
    return [int(r["season_id"]) for r in _query(sql, ["season_id"])]


def params_agenda(cfg: PipelineConfig) -> list[dict]:
    """``team_id`` (sigla) e ``season_id`` de cada time que jogou na temporada.

    Os times de cada temporada vêm da API de stats (``team/summary``); a sigla,
    que a URL do ``club-schedule-season`` espera, vem de ``nhl_raw_all_teams_id``.
    Temporada sem jogo ainda (próxima, na entressafra) devolve zero times.
    """
    s = _schema(cfg)
    siglas = {
        int(r["nhl_team_id"]): r["team_id"]
        for r in _query(
            f"""
            SELECT (payload ->> 'id')::INT AS nhl_team_id,
                   payload ->> 'triCode'   AS team_id
            FROM {s}.{T_TEAMS}
            """,
            ["nhl_team_id", "team_id"],
        )
    }

    http = HttpClient(logger, retries=3, backoff_factor=0.5, timeout=30)
    rows = []
    for season in _temporadas_agenda(cfg, s):
        body = http.get_json(
            URL_TIMES_DA_TEMPORADA, params={"cayenneExp": f"seasonId={season}"}
        )
        if body is None:
            logger.warning(f"⚠️ Sem a lista de times de {season}; temporada pulada")
            continue
        ids = {int(t["teamId"]) for t in body.get("data", [])} - {ID_PLACEHOLDER}
        sem_sigla = sorted(i for i in ids if i not in siglas)
        if sem_sigla:
            logger.warning(f"⚠️ {season}: time(s) sem sigla em teams: {sem_sigla}")
        rows += [
            {"team_id": siglas[i], "season_id": season}
            for i in sorted(ids)
            if i in siglas
        ]
    logger.info(f"🔎 {len(rows)} agenda(s) de time a requisitar")
    return rows


def params_jogos(cfg: PipelineConfig) -> list[dict]:
    """``game_id`` dos jogos já realizados na temporada que faltam carregar.

    "Faltam carregar" = não estão registrados em ``cfg.db_table`` na tabela de
    controle, cujo ``filename`` carrega o ``game_id`` (``raw_<id>_details.json``,
    ``raw_<id>_summary_details.json``, ``raw_<id>.json``).

    A temporada é a atual (maior id em ``nhl_raw_all_seasons_id``), ou a de
    ``options.season_id`` — é assim que se refaz uma temporada passada, cujos
    jogos o critério "temporada atual" já deixou para trás.
    """
    s = _schema(cfg)
    sql = f"""
    WITH jogos_realizados AS (
        SELECT DISTINCT (payload ->> 'id')::BIGINT AS game_id
        FROM {s}.{T_GAMES_SCHEDULE}
        WHERE {AGENDADO}
          AND {REALIZADO}
          AND (payload ->> 'season')::INT = {_temporada(cfg, s)}
    ),
    ja_ingeridos AS (
        SELECT (REGEXP_MATCH(filename, '([0-9]+)'))[1]::BIGINT AS game_id
        FROM {s}.{cfg.options["control_table"]}
        WHERE table_schema = '{s}'
          AND table_name = '{cfg.db_table}'
    )
    SELECT g.game_id
    FROM jogos_realizados AS g
    WHERE NOT EXISTS (
        SELECT 1 FROM ja_ingeridos AS i WHERE i.game_id = g.game_id
    )
    ORDER BY g.game_id
    """
    return _query(sql, ["game_id"])


def params_times(cfg: PipelineConfig) -> list[dict]:
    """``team_id`` (triCode), ``season_id`` e ``game_type_id`` da temporada atual.

    A URL de ``club-stats`` espera a sigla do time, não o id numérico: os times
    que jogaram vêm da agenda (``games_schedule``) e a sigla de ``teams`` (id 70 é o
    "placeholder" da NHL e fica de fora, como no staging do dbt).
    """
    s = _schema(cfg)
    sql = f"""
    WITH jogos_realizados AS (
        SELECT
            (payload ->> 'season')::INT         AS season_id,
            (payload ->> 'gameType')::INT       AS game_type_id,
            (payload -> 'homeTeam' ->> 'id')::INT AS home_team_id,
            (payload -> 'awayTeam' ->> 'id')::INT AS visiting_team_id
        FROM {s}.{T_GAMES_SCHEDULE}
        WHERE {AGENDADO} AND {REALIZADO}
    ),
    temporada_atual AS (
        SELECT MAX(season_id) AS season_id FROM jogos_realizados
    ),
    jogos AS (
        SELECT * FROM jogos_realizados
        WHERE game_type_id IN (2, 3)
          AND season_id = (SELECT season_id FROM temporada_atual)
    ),
    times_por_jogo AS (
        SELECT season_id, game_type_id, home_team_id AS nhl_team_id FROM jogos
        UNION
        SELECT season_id, game_type_id, visiting_team_id FROM jogos
    ),
    times AS (
        SELECT
            (payload ->> 'id')::INT AS nhl_team_id,
            (payload ->> 'triCode') AS team_id
        FROM {s}.{T_TEAMS}
        WHERE (payload ->> 'id')::INT <> {ID_PLACEHOLDER}
    )
    SELECT DISTINCT t.team_id, j.season_id, j.game_type_id
    FROM times_por_jogo AS j
    INNER JOIN times AS t ON t.nhl_team_id = j.nhl_team_id
    ORDER BY t.team_id, j.season_id DESC
    """
    return _query(sql, ["team_id", "season_id", "game_type_id"])


def _cte_jogadores(s: str) -> str:
    """CTEs ``base`` (temporada/tipo de jogo atuais) e ``jogadores``.

    A temporada vem da **agenda** (``games_schedule``), não da tabela de seasons:
    o endpoint de seasons já lista a temporada seguinte, que ainda não tem
    ``club_stats`` e zeraria a lista de jogadores.
    """
    return f"""
    WITH base AS (
        SELECT
            (payload ->> 'season')::INT        AS season_id,
            MAX((payload ->> 'gameType')::INT) AS game_type_id
        FROM {s}.{T_GAMES_SCHEDULE}
        WHERE {AGENDADO}
          AND (payload ->> 'season')::INT = (
              SELECT MAX((payload ->> 'season')::INT)
              FROM {s}.{T_GAMES_SCHEDULE}
              WHERE {AGENDADO}
          )
        GROUP BY 1
    ),
    club_stats AS (
        SELECT
            (payload ->> 'season')::INT   AS season_id,
            (payload ->> 'gameType')::INT AS game_type_id,
            payload
        FROM {s}.{T_CLUB_STATS}
    ),
    jogadores AS (
        SELECT DISTINCT (p ->> 'playerId')::INT AS player_id
        FROM club_stats AS c
        INNER JOIN base AS b
            ON c.season_id = b.season_id
            AND c.game_type_id = b.game_type_id,
            LATERAL JSONB_ARRAY_ELEMENTS(
                COALESCE(c.payload -> 'goalies', '[]'::JSONB)
                || COALESCE(c.payload -> 'skaters', '[]'::JSONB)
            ) AS p
    )
    """


def params_jogadores(cfg: PipelineConfig) -> list[dict]:
    """``player_id`` de goleiros e jogadores de linha da temporada atual."""
    sql = (
        _cte_jogadores(_schema(cfg))
        + """
    SELECT player_id FROM jogadores ORDER BY player_id
    """
    )
    return _query(sql, ["player_id"])


def params_jogadores_temporada(cfg: PipelineConfig) -> list[dict]:
    """``player_id`` com a ``season_id``/``game_type_id`` atuais (game log)."""
    sql = (
        _cte_jogadores(_schema(cfg))
        + """
    SELECT j.player_id, b.season_id, b.game_type_id
    FROM jogadores AS j
    CROSS JOIN base AS b
    ORDER BY j.player_id
    """
    )
    return _query(sql, ["player_id", "season_id", "game_type_id"])


# ------------------------------ extract/load ------------------------------


def extract_dynamic(
    cfg: PipelineConfig, params: Callable[[PipelineConfig], list[dict]]
) -> None:
    """Um JSON por linha de parâmetros: ``url_base``/``landing_file`` com ``{col}``.

    Com ``season_subdir`` os arquivos vão para ``landing_dir/<season_id>/``; com
    ``skip_existing`` (dados imutáveis, ``overwrite: false``) não rebaixa o que já
    está no landing.
    """
    rows = params(cfg)
    if not rows:
        logger.info("Nada a extrair.")
        return

    season_subdir = bool(cfg.options.get("season_subdir"))
    skip_existing = bool(cfg.options.get("skip_existing"))

    groups: dict[Path, list[tuple[str, str]]] = {}
    pulados = 0
    for row in rows:
        out_dir = (
            cfg.landing_dir / str(row["season_id"])
            if season_subdir
            else cfg.landing_dir
        )
        filename = cfg.landing_file.format(**row)
        if skip_existing and (out_dir / filename).exists():
            pulados += 1
            continue
        groups.setdefault(out_dir, []).append((cfg.url_base.format(**row), filename))

    if pulados:
        logger.info(f"⏭️ {pulados} arquivo(s) já no landing.")
    if not groups:
        logger.info("Nada a extrair.")
        return

    # API pública sem auth; retry curto para não travar lotes de milhares de IDs.
    http = HttpClient(logger, retries=3, backoff_factor=0.5, timeout=10)
    workers = int(cfg.options.get("workers", 1))
    total = sum(len(t) for t in groups.values())
    logger.info(f"📥 Extraindo {total} arquivo(s) para {cfg.landing_dir}")
    falhas = sum(
        http.fetch_and_save_many(tasks, out_dir, workers=workers)
        for out_dir, tasks in groups.items()
    )
    ensure_some_success(total, falhas, "arquivo(s)", log=logger)


def latest_season_files(cfg: PipelineConfig) -> list[Path]:
    """Arquivos da subpasta de temporada mais recente do landing."""
    seasons = [d for d in cfg.landing_dir.iterdir() if d.is_dir()]
    if not seasons:
        return []
    latest = max(seasons, key=lambda p: p.name)
    return sorted(latest.glob(cfg.options.get("file_pattern") or cfg.landing_file))


def load_latest_season(cfg: PipelineConfig) -> None:
    """Load ``jsonb`` restrito à temporada mais recente (``season_subdir``)."""
    files = latest_season_files(cfg)
    if not files:
        logger.warning(f"⚠️ Nenhuma temporada em {cfg.landing_dir}")
        return
    JsonbLoader(
        PostgresClient(log=logger),
        schema=cfg.db_schema,
        control_table=cfg.options["control_table"],
        log=logger,
    ).load_files(
        files,
        cfg.db_table,
        array_key=cfg.options.get("array_key"),
        overwrite=bool(cfg.options.get("overwrite", False)),
    )


ETLS = {
    # estáticos: 1 request, full refresh
    "seasons": Etl(),
    "teams": Etl(),
    # dinâmicos: IDs de uma consulta na raw (params_*), sem dbt no meio
    "games_schedule": Etl(extract=partial(extract_dynamic, params=params_agenda)),
    "games_summary_details": Etl(extract=partial(extract_dynamic, params=params_jogos)),
    "games_details": Etl(extract=partial(extract_dynamic, params=params_jogos)),
    "play_by_play": Etl(extract=partial(extract_dynamic, params=params_jogos)),
    "club_stats": Etl(extract=partial(extract_dynamic, params=params_times)),
    "player_game_log": Etl(
        extract=partial(extract_dynamic, params=params_jogadores_temporada),
        load=load_latest_season,
    ),
    "players": Etl(extract=partial(extract_dynamic, params=params_jogadores)),
}

if __name__ == "__main__":
    run_source(CONFIG_FILE, ETLS)
    # uv run python -m pipelines.esportes.nhl.nhl_etl [entidade ...] [--steps ...]
