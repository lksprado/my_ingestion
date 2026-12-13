# Pipeline: TSE (receitas de campanha)

Receitas declaradas nas prestações de contas eleitorais do TSE, de 2002 em diante:
candidatos, comitês, partidos/órgãos partidários e doador originário. É onde estão
as doações de pessoas jurídicas (não há arquivo separado de "doações por CNPJ").

## Fluxo (`tse_etl.py`)

| Source | Tabela | Arquivos |
|---|---|---|
| `receitas_candidatos` | `raw_tse.receitas_candidatos` | 2002-2026 |
| `receitas_comites` | `raw_tse.receitas_comites` | 2002-2014 (comitês deixaram de existir depois) |
| `receitas_partidos` | `raw_tse.receitas_partidos` | 2010-2016 partidos, 2018+ órgãos partidários |
| `receitas_doador_originario` | `raw_tse.receitas_doador_originario` | 2018+ (candidatos e órgãos partidários) |

1. **extract** — no-op (sem `base_url`). O landing é o lake
   `${LAKE_ROOT}/raw/demodados/tse/contas_eleitorais/`, alimentado à mão: zips do
   portal de dados abertos do TSE em `_zips/` e extração por `_scripts/extrair.py`
   (ver o `README.md` do lake), em partições `prestacao_contas/ano=AAAA/conjunto=...`.
2. **transform** — `arquivos` resolve os globs de `options.arquivos` (lista explícita
   por ano no YAML; glob sem arquivo derruba a etapa) e `parse_receitas` lê cada um
   (Latin-1, `;`, tudo texto) para `core.write_bronze_streaming`, do ano mais novo
   ao mais antigo.
3. **load** — full refresh (`TRUNCATE` + `COPY`). Os arquivos do ano corrente são
   republicados pelo TSE com o mesmo nome, então controle por arquivo perderia a
   atualização.

## Como executar

```bash
uv run python -m pipelines.eleicoes.tse.tse_etl                       # as quatro
uv run python -m pipelines.eleicoes.tse.tse_etl receitas_candidatos --steps transform
```

`receitas_candidatos` é a pesada (vários GB de bronze); as outras levam segundos.

## Prod

- O landing de prod (lake do atb) também é alimentado à mão: só os arquivos de
  receitas, enviados uma vez e a cada atualização dos zips:
  ```bash
  rsync -av --prune-empty-dirs --include='*/' --include='[Rr]eceita*' \
    --exclude='*' ${LAKE_ROOT}/raw/demodados/tse/contas_eleitorais/ \
    atb:/srv/lake/buckets/raw/demodados/tse/contas_eleitorais/
  ```
- O parse lê as colunas como `string[pyarrow]`: o Airflow precisa do `pyarrow`
  (`requirements.txt` do `my_orchestrator`). Sem ele o `receitas_candidatos` não
  cabe na memória (com ele, ~6 GB de pico).
- A DAG roda as entidades em sequência e só manualmente (dado histórico).

## A tabela

- **Larga**: os layouts de cada época ficam lado a lado, unidos pelo nome
  sanitizado da coluna (`"CPF/CNPJ do doador"` de 2012 vira `cpf_cnpj_do_doador`,
  `NR_CPF_CNPJ_DOADOR` de 2018 vira `nr_cpf_cnpj_doador`). Coluna de outra época
  fica nula. A unificação é do dbt, por época.
- **Linhagem**: `ano` e `conjunto` (partições do caminho) e `arquivo` (caminho
  relativo ao landing). `arquivo_origem` é o nome do bronze, como em toda raw.
- Valores sem espaços nas pontas (2010 completa as linhas com espaços); vazio é NULL.
  Valores com vírgula decimal e datas `dd/mm/aaaa`, como vieram.
- Cabeçalhos de 2004-2008 que são a expressão SQL que gerou a coluna são
  renomeados: `RTRIM(LTRIM(DR.X))` → `x_trim`, `DECODE(REC.X,...)` → `x_decode`.

## Armadilhas

- Por arquivo: a partir de 2012 entra só o `_brasil` (os por UF foram removidos do
  lake); 2010 não tem `_brasil` e entra por UF (`candidato/<UF>/`, com `BR` para os
  nacionais).
- `ano=2014/conjunto=final` traz cópias dos `_sup` de `conjunto=final_sup`: só o
  `final_sup` entra.
- `ano=2016/conjunto=final/*_2016_sup.txt` têm só cabeçalho e ficam fora.
- O glob dos candidatos 2018+ (`receitas_candidatos_[0-9][0-9][0-9][0-9]_BRASIL.csv`)
  não pode casar o `..._doador_originario_...`.
- 2010-2014: muita doação empresarial ia ao partido/comitê e era repassada; em 2014
  há colunas de doador originário dentro das próprias receitas.
- **LGPD**: CPFs de candidatos e de doadores pessoa física entram na raw como
  vieram; mascarar no dbt.
- Fora daqui por ora: despesas, `cnpj_campanha` (largura fixa),
  `cnpj_diretorios_partidarios` e `fefc_fp`.
