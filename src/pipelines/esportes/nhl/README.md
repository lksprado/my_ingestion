# Pipeline: NHL

Extrai estatísticas de hóquei das APIs públicas da NHL (`api-web.nhle.com` e
`api.nhle.com/stats`) e carrega os JSONs **sem transformação** em tabelas JSONB
(`payload`, `source_filename`, `loaded_at_utc`) no schema `raw_nhl` (`load: jsonb` no YAML). A
normalização acontece no dbt [`my_analytics`](https://github.com/lksprado/my_analytics),
que consome `raw_nhl` **a jusante**: nenhum passo deste pipeline depende dele.

Migrado do repo `nhl-extraction` (submódulo `include/nhl_extraction` do airflow3).

## O que coleta

ETL em `nhl_etl.py` (todas as entidades); configuração em `nhl_config.yml`.

| Entidade | Tabela | Carga |
|---|---|---|
| `seasons` | `raw_nhl.nhl_raw_all_seasons_id` | full (anual) |
| `teams` | `raw_nhl.nhl_raw_all_teams_id` | full (anual) |
| `games_schedule` | `raw_nhl.nhl_raw_all_games_schedule` | full (diário; baixa só as temporadas recentes, carrega o landing inteiro) |
| `games_summary_details` | `raw_nhl.nhl_raw_all_games_summary_details` | incremental |
| `games_details` | `raw_nhl.nhl_raw_all_games_details` | incremental |
| `play_by_play` | `raw_nhl.nhl_raw_all_play_by_play` | incremental |
| `club_stats` | `raw_nhl.nhl_raw_all_club_stats` | full |
| `player_game_log` | `raw_nhl.nhl_raw_all_player_game_log` | full (temporada mais recente) |
| `players` | `raw_nhl.nhl_raw_all_players` | full |

Os nomes de tabela e de pasta (`raw/nhl/single`, `raw/nhl/raw_all_games_details`…)
**fogem do padrão** `raw_<fonte>.<entidade>` do monorepo de propósito: o dbt os
referencia em `_sources.yml` e o lake já tem centenas de milhares de JSONs nesses
diretórios. Só
o schema segue o padrão (`raw_nhl`, chave `db_schema` do YAML).

## Como funciona

Em `ETLS`, as entidades **estáticas** usam o extract padrão da `core` (uma requisição
a `base_url`); as **dinâmicas** usam `extract_dynamic`, que recebe por `functools.partial`
a função `params_*` que descobre quais IDs requisitar e depois pede
`base_url.format(**linha)`. Não há transform. O load é o modo `jsonb` da `core`
(`JsonbLoader`, controle em `raw_nhl.nhl_ingestion_control`); só `player_game_log`
usa um `load_fn` próprio para carregar a temporada mais recente.

## De onde vêm os IDs (sem dbt)

As consultas de parâmetro leem o **mesmo banco da carga** (`PostgresClient()`,
não `models_target`), só o schema `raw_nhl`:

| Função | Entidades | O que devolve |
|---|---|---|
| `params_agenda` | `games_schedule` | `team_id` (triCode) e `season_id` dos times de cada temporada: as duas mais recentes de `nhl_raw_all_seasons_id`, ou `options.season_id`. Os times vêm da API de stats (`team/summary`), a sigla de `nhl_raw_all_teams_id` |
| `params_jogos` | `games_details`, `games_summary_details`, `play_by_play` | `game_id` dos jogos encerrados oficialmente (`gameState = OFF`) na temporada atual que ainda não constam de `cfg.db_table` na tabela de controle |
| `params_times` | `club_stats` | `team_id` (triCode), `season_id`, `game_type_id` dos times com jogo realizado na temporada atual, tipos 2 e 3 |
| `params_jogadores` | `players` | `player_id` de goleiros e jogadores de linha em `nhl_raw_all_club_stats` na temporada/tipo atuais |
| `params_jogadores_temporada` | `player_game_log` | os mesmos `player_id` com `season_id`/`game_type_id` |

O critério de "já tenho" é a tabela de controle da ingestão — o metadado que o
próprio `JsonbLoader` grava —, e não um objeto do dbt: nenhuma etapa aqui depende
de uma execução do `my_analytics`.

`params_jogadores*` derivam a temporada da **agenda** (`games_schedule`), não de
`nhl_raw_all_seasons_id`: o endpoint de seasons já lista a temporada seguinte, que
ainda não tem `club_stats` e zeraria a lista de jogadores. É o mesmo critério que as
views usavam.

## Ordem de execução

`teams` traduz id → triCode para a agenda e para `club_stats`; `games_schedule` é a
base de tudo (é dela que saem os jogos realizados); `club_stats` alimenta `players` e
`player_game_log`. Sem dbt no meio:

```bash
uv run python -m pipelines.esportes.nhl.nhl_etl seasons teams games_schedule  # 1) base
uv run python -m pipelines.esportes.nhl.nhl_etl \
    games_summary_details games_details play_by_play \
    club_stats player_game_log players                            # 2) os seis dinâmicos
```

`seasons` e `teams` mudam uma vez por ano (rodar em outubro:
`nhl_etl seasons teams`). Rodar `nhl_etl` sem entidades executa as nove na ordem de
`ETLS`, que já é essa. Uma entidade que falha não aborta as demais. `--steps load`
recarrega o landing sem bater na API.

## Configuração

`nhl_config.yml`: no topo, `load: jsonb` e `control_table`; um source por endpoint
com seu bloco `options` (documentado no cabeçalho do YAML): `overwrite`, `array_key`,
`file_pattern`, `season_subdir`, `skip_existing` e `workers` (threads; default 1, seja
gentil com a API). **Quais IDs requisitar não está no YAML** — é a `params_*` amarrada
em `ETLS`.

Credenciais: só o Postgres do `.env` da raiz (perfil `DB__<ENV>__*`). Em dev tudo
acontece no `ingestion_sandbox`; em prod, no banco do Airflow. Para testar um
incremental no sandbox, antes rode `scripts/raw_copy.sh seed raw_nhl` — senão o
controle de ingestão está vazio e os `params_*` pedem a temporada inteira.

## Backfill de uma temporada passada

`params_jogos` olha para a temporada atual (maior id em `nhl_raw_all_seasons_id`).
Quando a API publica a temporada seguinte — o que acontece meses antes do primeiro
jogo —, o que ficou faltando da anterior sai do escopo e nunca mais é pedido. Para
fechar esse buraco, passe `options.season_id`:

```python
from core import GenericETL, PipelineConfig, setup_logger
from pipelines.esportes.nhl.nhl_etl import CONFIG_FILE, extract_dynamic, params_jogos

setup_logger()
for entidade in ("games_details", "games_summary_details", "play_by_play"):
    cfg = PipelineConfig.from_yaml(CONFIG_FILE, entidade)
    cfg.options["season_id"] = 20252026
    extract_dynamic(cfg, params=params_jogos)
    GenericETL(cfg).load()
```

Não dá para usar `build_etl` aqui: ele relê o YAML e perderia o `season_id`.

O mesmo vale para o **histórico da agenda**: o diário só baixa as duas temporadas mais
recentes, mas o load recarrega tudo o que está em `raw_club_schedule/`. Para trazer
temporadas antigas, uma vez:

```python
from core import GenericETL, PipelineConfig, PostgresClient, setup_logger
from pipelines.esportes.nhl.nhl_etl import CONFIG_FILE, extract_dynamic, params_agenda

setup_logger()
temporadas = PostgresClient().read_sql(
    "SELECT payload::INT AS s FROM raw_nhl.nhl_raw_all_seasons_id ORDER BY 1"
)["s"]
cfg = PipelineConfig.from_yaml(CONFIG_FILE, "games_schedule")
for season in temporadas:
    cfg.options["season_id"] = int(season)
    extract_dynamic(cfg, params=params_agenda)
GenericETL(cfg).load()
```

O load não precisa de `season_id`: o `JsonbLoader` pega do landing o que ainda não
está na tabela de controle. `skip_existing` continua valendo, então o que já foi
baixado não é rebaixado.

## Idempotência

`core.jsonb.JsonbLoader` registra cada arquivo carregado em
`raw_nhl.nhl_ingestion_control` (nome preservado do repo original — o banco já tem o
histórico). Pipelines com `overwrite: false` só inserem arquivos que não constam lá;
os com `overwrite: true` truncam a tabela e limpam o controle antes de recarregar.
Como os `params_*` leem esse mesmo controle, extract e load enxergam o mesmo delta.

## Armadilhas

- O endpoint de jogos da API de stats (`/stats/rest/en/game`) só aceita
  `cayenneExp=id=<game_id>`: qualquer listagem devolve `400 Invalid filter`. Por isso a
  agenda vem do `club-schedule-season` do api-web. A tabela antiga
  `nhl_raw_all_games_summary` ficou congelada (nunca `DROP`).
- Cada jogo aparece duas vezes em `nhl_raw_all_games_schedule` (agenda do mandante e do
  visitante): consultas e dbt deduplicam por `id`. Jogos fora dos calendários dos clubes
  (ex.: torneio olímpico) não entram.
- Temporada sem jogo ainda: `team/summary` devolve zero times e a agenda dela só
  aparece depois do primeiro jogo.
- A API devolve 404 para jogos ainda não realizados: o `HttpClient` loga e pula.
  O `params_jogos` já filtra por jogo encerrado oficialmente (`gameState = OFF`).
- `player_game_log` grava em `raw_game_log/<season_id>/` e carrega **só a pasta de
  maior nome** (temporada mais recente). Para recarregar uma temporada antiga, use
  o `JsonbLoader` direto com os arquivos da pasta.
- Na entressafra, `players` e `player_game_log` devolvem zero parâmetros: a agenda já
  tem a temporada seguinte, mas `club_stats` ainda é da anterior. Volta ao normal no
  primeiro jogo realizado.
- Volumes: `games_details` e `summary_details` têm dezenas de milhares de arquivos cada; a primeira
  carga completa leva horas. Depois disso é só o delta — e `skip_existing` evita
  rebaixar o que já está no landing.
