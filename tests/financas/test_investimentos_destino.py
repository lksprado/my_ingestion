"""Finanças pessoais nunca podem cair no banco do my_analytics nem em prod."""

import pytest

from core import PipelineConfig
from pipelines.financas.investimentos.investimentos_etl import CONFIG_FILE, ETLS


@pytest.mark.parametrize("entidade", sorted(ETLS))
@pytest.mark.parametrize("env", ["dev", "prod"])
def test_investimentos_carrega_no_banco_finances(entidade, env):
    cfg = PipelineConfig.from_yaml(CONFIG_FILE, entidade, env=env, criar_dirs=False)
    assert cfg.db_target == "finances"
