# TCC: Data Lakehouse Steam para Previsão de Sucesso de Jogos

TCC do MBA em Data Science e Big Data da UFPR (https://mba-dsbd.inf.ufpr.br/).
Autor: Everton da Silva Tracz. Entrega final em formato de artigo para congresso.

## Objetivo

O foco principal é a **modelagem de um data lakehouse completo** com dados públicos da Steam
(a camada bronze é o data lake de dados brutos; prata e ouro são tabelas Iceberg com catálogo, o lakehouse).
A previsão do sucesso de um jogo no lançamento é o caso de uso que justifica a arquitetura.

Título de trabalho: *Modelagem de um Data Lakehouse com Dados Públicos da Steam para Previsão do Sucesso de Jogos Digitais*.

## Prazos

- Proposta: 12/12/2026
- Entrega e apresentação: junho de 2027

## Decisões já tomadas

- Arquitetura medallion: bronze (JSON bruto) → prata (modelo normalizado) → ouro (features e modelo estrela).
- Máximo possível de software open source, rodando localmente em Docker Compose (Windows + WSL2).
- Atributos dos jogos versionados com **SCD tipo 2** (via dbt snapshots), para evitar vazamento de dados:
  as features usam só o estado do jogo antes da data de lançamento.
- Treino e teste separados **por data de lançamento**, nunca aleatoriamente.
- **Validação prospectiva:** acompanhar jogos "em breve", registrar previsões antes do lançamento
  (modelo congelado até o início de abril de 2027) e comparar com o resultado real em maio.
- Variável-alvo ainda em aberto: % de reviews positivas (com mínimo de reviews) ou nº de reviews em 30/90 dias.
  Se for janela de 30 dias, a janela de teste real vai até lançamentos de meados de abril.

## Stack

| Função | Ferramenta |
|---|---|
| Ingestão | Python (requests) |
| Orquestração | Apache Airflow |
| Storage S3 | SeaweedFS (alternativa: Garage). **Não usar MinIO**: a edição comunitária foi arquivada e não publica mais binários |
| Formato de tabela | Apache Iceberg |
| Catálogo de tabelas | Apache Polaris (REST catalog) |
| Processamento bronze → prata | Apache Spark (PySpark) |
| Modelagem prata → ouro, SCD2 | dbt-core + dbt-trino |
| Consulta SQL | Trino |
| Qualidade | dbt tests + Great Expectations |
| Catálogo de dados e linhagem | OpenMetadata (ou dbt docs, se faltar RAM) |
| ML | scikit-learn / LightGBM + MLflow |
| Dashboards | Apache Superset |
| Metadados | PostgreSQL único |

## Fontes de dados

- `store.steampowered.com/api/appdetails`: detalhes, preço (centavos, `cc=br`), gêneros, categorias, data de lançamento (texto em PT, ex. "25 set. 2025"). Sem chave. Limite aprox. 200 req / 5 min.
- `store.steampowered.com/appreviewhistogram/<appid>`: contagem de reviews positivas/negativas por mês (`rollups`, desde a primeira review) e por dia nos últimos 30 dias (`recent`). Sem chave. Não traz texto nem autor.
  O endpoint de reviews completas (`appreviews/<appid>?json=1`) redireciona (302) para a home da loja desde 27/11/2026; o notebook verifica se ele voltou.
  Atenção: o histograma começa na primeira review (pode ser acesso antecipado), não na data de lançamento 1.0, e o total não bate exatamente com `recommendations` do appdetails.
- `ISteamUserStats/GetNumberOfCurrentPlayers`: jogadores agora, **sem histórico**. Coletado até 3 vezes ao dia (uma por janela de 8 h UTC), só de jogos lançados; a análise usa a média diária.
- `IStoreService/GetAppList`: catálogo completo. Precisa de chave (`STEAM_API_KEY`).
- SteamSpy `api.php?request=appdetails`: tags de usuário e faixa de donos. 1 req/s.
- Busca da loja com `filter=comingsoon`: lista de jogos em breve (HTML dentro de JSON, frágil).

## Convenções

- Camada bronze: `bronze/<fonte>/dt=<AAAA-MM-DD>/<HHMMSS>_parte<NNN>.jsonl` (desde 11/12/2026; antes, um `<chave>_<HHMMSS>.json` por jogo),
  uma linha por consulta com o envelope `{coletado_em_utc, chave, resposta}` e a resposta sem transformação. Datas em UTC.
- Nunca commitar a chave da API nem a pasta `dados/`.
- LGPD: `author.steamid` das reviews é dado pessoal. Descartar ou aplicar hash na camada prata.
- Código, comentários e documentação em português.

## Cronograma

| Fase | Período | Entrega |
|---|---|---|
| 0. Proposta | até 12/12/2026 | Exploração da API, coletor mínimo rodando, proposta escrita |
| 1. Infra e bronze | dez/2026 a jan/2027 | Docker Compose (SeaweedFS, Postgres, Airflow), DAGs de coleta, backfill de reviews, revisão bibliográfica |
| 2. Prata | fev/2027 | Spark + Iceberg + Polaris + Trino, dimensões e fatos, SCD2, testes de qualidade |
| 3. Ouro | mar/2027 | Tabela de features no lançamento, modelo estrela, Superset, linhagem |
| 4. Modelo | mar a abr/2027 | Baseline, LightGBM, MLflow, modelo congelado e previsões registradas |
| 5. Validação e artigo | mai/2027 | Comparação previsto x real, artigo, slides |
| 6. Fechamento | jun/2027 | Revisão com orientador, entrega e apresentação |

## Estado atual (03/12/2026)

- `explorar_api_steam.ipynb`: notebook de exploração das fontes, executado em 27/11/2026 (saídas em `explorar_api_steam.executado.ipynb`). Só o `GetAppList` não rodou, por falta da `STEAM_API_KEY`.
- `coletor.py`: coletor (`jogadores`, `em_breve`, `detalhes`, `reviews`, `diaria`). Grava em `dados/` ou, com `S3_BUCKET` definido,
  num bucket S3. Sai com código 1 quando uma fonte falha por inteiro.
  - Controle em `controle/jogos.json` (substituiu `appids.txt`): jogo entra pelo "em breve", é marcado como lançado no primeiro dia
    com `coming_soon = false` e sai do acompanhamento 90 dias depois. SteamSpy a cada 7 dias por jogo; reviews e jogadores só de lançados.
  - `jogadores` e `diaria` coletam no máximo uma vez por período (janela de 8 h / dia), registrado em `controle/ultimas_execucoes.json`;
    disparos extras encerram em segundos. `--forcar` ignora essa trava.
- `.github/workflows/coleta.yml`: coleta no GitHub Actions, gravando no bucket. Disparos de hora em hora (jogadores) e 5 por dia (diária),
  porque o agendador do GitHub descarta a maioria: na 1ª semana chegaram 2 a 4 de 24 disparos por dia, e a diária atrasou até 17 h.
  O PC não fica ligado 24h, por isso a coleta roda na nuvem; a Oracle Free Tier exigiu CNPJ no cadastro e foi descartada.
- Repositório: https://github.com/Verttoo/tcc-steam-datalake (público; secrets do bucket R2 `tcc-steam-bronze` no Actions).
  `STEAM_API_KEY` criada e guardada como variável de ambiente do usuário no Windows.
- Primeira coleta diária no Actions concluída com sucesso em 03/12/2026 (~20 min).
- `proposta/`: proposta de TCC (`proposta.html` → PDF gerado com o Edge em modo headless). Termo adotado: **data lakehouse** (08/12/2026).
- Pendente: acompanhar as execuções agendadas, revisar e enviar a proposta à UFPR até 12/12, definir orientador.
