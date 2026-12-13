# Contexto do projeto: Grassroots (empresas doadoras de campanha)

Arquivo de handoff para o Claude Code. Resume decisoes tomadas em conversa no claude.ai (Projeto "Grassroots") em 2026-12-11.

## Produto
- Plataforma de dados com paywall para **campanhas eleitorais** (primeiro publico escolhido):
  "quais empresas da minha cidade podem doar, quanto e para quem ja doaram?"
- Inspiracao: Grassroots Analytics (EUA), que vende listas de doadores para campanhas.
- Motivo: a PEC do ajuste fiscal teve, em 11/12/2026, o teto de doacao empresarial retirado pela Camara.
  Ainda falta promulgacao e regulamentacao (destino partido x candidato, transparencia).
  Primeira eleicao provavel: municipais 2028.
- Doacao empresarial so existiu ate 2014 (STF proibiu em 2015). A base historica 2002-2014 e o ativo central.
- Clientes: consultorias/marqueteiros, coordenadores financeiros de campanha, diretorios partidarios.
- Features MVP: busca por municipio/UF; perfil da empresa (CNAE, porte, socios, contato do CNPJ);
  ponte socio -> empresas ativas hoje (muitas doadoras de 2002-2014 fecharam); score de propensao
  (lookalike); afinidade partidaria por empresa; filtro de risco (CEIS/CNEP, contratos publicos,
  concessionarias); exportacao CSV.
- LGPD: opiniao politica e dado sensivel. Afinidade so por CNPJ. Nao ligar doacoes de pessoa fisica
  de socios sem parecer juridico. Mascarar CPF de socios.

## Stack
Python, DuckDB, PostgreSQL, dbt, Airflow, Metabase. Ambiente Linux.

## Dados brutos (camada raw)
Raiz: `/media/lucas/Files/2.Projetos/0.mylake/raw/demodados/tse/contas_eleitorais/`
(ver `README.md` dessa pasta). Particoes Hive-style:

```
prestacao_contas/ano=AAAA/conjunto=...
  2002-2010   conjunto=prestacao_contas   (arquivos por tipo, sem UF)
  2012, 2014  conjunto=final              (so arquivos *_brasil.txt; 2014 tem tambem conjunto=final_sup)
  2016        conjunto=final | final_sup  (so *_brasil)
  2018-2026   conjunto=candidatos | orgaos_partidarios  (so *_brasil)
cnpj_campanha/ano=AAAA/              CNPJ criado para cada campanha (NAO e CNPJ de doador)
cnpj_diretorios_partidarios/ano=2015/
fefc_fp/ano=2020|2024/
_zips/                originais; _zips/_nao_extrair/ = conjuntos removidos de proposito
_scripts/extrair.py   extrator retomavel (pula destinos com _SUCCESS)
```

Limpeza ja feita: removidos arquivos por UF quando ha `_brasil` (de 2014+ o _brasil e a soma exata
das UFs; em 2012 o _brasil e geracao posterior, mais completa e com mais colunas), 2016
prestacao_contas/relatorio_financeiro, extrato_bancario, extrato_campanha, documentos.

### Formato dos arquivos
- Encoding Latin-1, separador `;`, campos entre aspas, layout muda por epoca.
- Nao ha arquivo separado de "doacoes por CNPJ": as doacoes de empresas estao nos arquivos de
  **receitas** (candidatos, comites, partidos). Filtrar por `CPF/CNPJ do doador` com 14 digitos
  ou `Tipo receita` = "Recursos de pessoas juridicas".
- 2002-2006: nomes/pastas diferentes, ex. `prestacao_contas_2002/2002/Candidato/Receita/ReceitaCandidato.csv`
  e `.../Comitê/Receita/ReceitaComite.csv`.
- 2008: `receitas_candidatos_2008_brasil.csv`, `receitas_comites_2008_brasil.csv`.
- 2010: `candidato/<UF>/ReceitasCandidatos.txt` (por UF, sem arquivo brasil) + comites/partidos.
- 2012 `receitas_candidatos_2012_brasil.txt` colunas: Cód. Eleição; Desc. Eleição; Data e hora;
  Sequencial Candidato; UF; Numero UE; Municipio; Sigla Partido; Numero candidato; Cargo;
  Nome candidato; CPF do candidato; Numero Recibo Eleitoral; Numero do documento;
  CPF/CNPJ do doador; Nome do doador; Nome do doador (Receita Federal); Sigla UE doador;
  Número partido doador; Número candidato doador; Cod setor econômico do doador;
  Setor econômico do doador; Data da receita; Valor receita; Tipo receita; Fonte recurso;
  Especie recurso; Descricao da receita. (~2,78 mi linhas; ~120 mil de pessoa juridica)
- 2010-2014: muita doacao empresarial ia para partido/comite e era repassada ("doacao oculta").
  Ingerir receitas de comites e partidos; usar "doador originario" quando existir (2014; 2024 tem
  arquivo `receitas_candidatos_doador_originario_*`).
- Valores com virgula decimal; datas dd/mm/aaaa.

## Plano de ingestao (proximo passo)
1. Ler com DuckDB: `read_csv(..., encoding='latin-1', delim=';', all_varchar=true,
   union_by_name=true, filename=true, hive_partitioning=true)`.
2. Carregar no Postgres, schema `raw_tse`, tudo texto, uma tabela por tipo de arquivo com todos os
   anos: receitas_candidatos, receitas_comites, receitas_partidos (inclui orgaos_partidarios 2018+),
   receitas_doador_originario, despesas_*, cnpj_campanha. Colunas de linhagem:
   arquivo_origem, ano, conjunto, _carregado_em. (extensao `postgres` do DuckDB ou COPY)
   O mapeamento arquivo -> tabela deve ser uma lista explicita (nomes variam por epoca).
3. dbt: stg_tse__receitas_<epoca> (2002-2006, 2008-2010, 2012-2014, 2016+) -> int_receitas_unificadas
   -> filtro PJ -> ponte com base CNPJ da Receita Federal (empresas, estabelecimentos, socios).
4. Airflow: DAG extrair -> carregar raw_tse -> dbt build.
Comecar por `prestacao_contas/ano=2012/conjunto=final/receitas_candidatos_2012_brasil.txt`.

## Outras fontes a integrar depois
- CNPJ Receita Federal (dados abertos mensais).
- Portal da Transparencia (contratos), CEIS/CNEP, emendas parlamentares.
