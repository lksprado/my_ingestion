# U.S. Census Bureau

Quantidade de empresas por tipo de atividade (código NAICS) nos EUA ao longo do tempo, com foco em
small business. ETL em `census_etl.py`; configuração em `census_config.yml`.

## O que coleta

| Entidade | Origem | Uma linha por | Destino |
|---|---|---|---|
| `cbp` | [County Business Patterns](https://www.census.gov/programs-surveys/cbp.html) | ano, NAICS (2 a 6 dígitos) e tamanho do **estabelecimento** | `raw_census.cbp` |
| `nes` | [Nonemployer Statistics](https://www.census.gov/programs-surveys/nonemployer-statistics.html) | ano e NAICS (2 a 6 dígitos); negócios **sem funcionários** | `raw_census.nes` |
| `bds` | [Business Dynamics Statistics](https://www.census.gov/programs-surveys/bds.html) | ano, NAICS (2 a 4 dígitos) e tamanho da **firma** | `raw_census.bds` |
| `bfs_mensal` | [Business Formation Statistics](https://www.census.gov/econ/bfs/) | série, setor, geografia (EUA, regiões e estados) e mês | `raw_census.bfs_mensal` |
| `bfs_semanal` | idem | NAICS (2 e 3 dígitos) e semana, só EUA | `raw_census.bfs_semanal` |

`cbp`, `nes` e `bds` contam empresas que existem e saem com um ano ou mais de atraso. A BFS conta
**pedidos** de EIN: é atual e antecipa aberturas, mas muitos pedidos não viram negócio ativo e ela
não registra fechamentos. O arquivo mensal costuma estar mais em dia que o semanal.

As entidades são independentes; a ordem de execução não importa.

## Como executar

```bash
uv run python -m pipelines.economia.census.census_etl
uv run python -m pipelines.economia.census.census_etl cbp nes --steps transform,load
```

`cbp`, `nes` e `bds` exigem `CENSUS_API_KEY` no `.env`
([chave grátis](https://api.census.gov/data/key_signup.html)); a BFS não usa chave.

- **`cbp` e `nes`**: um JSON por ano no landing; só baixa os anos que faltam. Para captar a revisão
  de um ano, apague o JSON dele e rode de novo.
- **`bds`, `bfs_mensal` e `bfs_semanal`**: baixadas inteiras a cada execução, porque a origem revisa
  a série toda.

## Como ler os dados

- **Zero pode ser sigilo.** A API grava `0` quando retém um valor e marca a coluna `<medida>_f`:
  `D`, `S`, `N` e `X` são valores retidos ou indisponíveis, e letras de `a` a `m` em `emp_f` são a
  faixa de emprego do valor retido. Trate esses como nulos. `r` (revisado) e `G`, `H`, `J` (ruído)
  acompanham valores válidos. Na `bfs_mensal` a marca vem no próprio `valor`.
- **Não some as fontes.** `cbp` conta estabelecimentos, `bds` conta firmas e `nes` conta negócios sem
  funcionários.
- **`faixa_tamanho = '001'` é o total.** Toda consulta a `cbp` e `bds` filtra o total ou as faixas.
  Na `bds` há faixas que se sobrepõem: `635` (1 a 19) = `612` + `620` + `630`, por exemplo.
- **Para small business, prefira a `bds`.** A faixa do `cbp` é do estabelecimento: uma loja pequena
  de uma grande rede aparece como pequena.
- **Firmas não somam entre setores.** Na `bds`, a firma que atua em dois setores conta nos dois; o
  total é a linha `naics = '00'`.
- **A menor faixa do `cbp` muda de código**: `212` até 2016, `210` a partir de 2017.
- **A partir de 2017 o `cbp` omite células** com pouquíssimos estabelecimentos, e a soma das faixas
  pode ficar um pouco abaixo do total.
- **A versão do NAICS muda** (`naics_versao`, em `cbp` e `nes`). Para série longa, use o setor
  (2 dígitos, com `31-33`, `44-45` e `48-49`); abaixo disso é preciso a tabela de correspondência.
- **A `nes` tem quebra metodológica em 2022**, e o ano de 2008 não traz `naics_descricao`.

## Armadilhas

- O nome das variáveis muda a cada ano (`NAICS1997`, `NAICS2022`; `_TTL` ou `_LABEL`). O
  `build_params` decide pelo `variables.json` do ano; medida que sumir de lá derruba o extract.
- Chave inválida não dá 401: a API responde 200 com uma página HTML, e o extract falha.
- Na `bds`, `time=from 1978` devolve só o ano mais recente, sem erro. A série vem com `YEAR=*`.
- Ano ainda não publicado aparece no log como erro 404 seguido de "ainda não publicado". É esperado.
- A semana da `bfs_semanal` é do calendário da BFS, não a ISO: use `inicio_semana` e `fim_semana`.
