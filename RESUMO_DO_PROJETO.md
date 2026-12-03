# Resumo do projeto: Data Lake Steam para previsão de sucesso de jogos

*Atualizado em 27/11/2026. Este arquivo reúne tudo o que foi decidido, feito, testado e o que ainda falta.*

---

## Sumário

1. [Visão geral](#1-visão-geral)
2. [Arquitetura proposta](#2-arquitetura-proposta)
3. [Fontes de dados: o que cada uma traz (testado)](#3-fontes-de-dados-o-que-cada-uma-traz-testado)
4. [O que já foi feito, passo a passo](#4-o-que-já-foi-feito-passo-a-passo)
5. [Achados importantes da exploração](#5-achados-importantes-da-exploração)
6. [Decisões em aberto](#6-decisões-em-aberto)
7. [Próximos passos imediatos (até a proposta, 12/12/2026)](#7-próximos-passos-imediatos-até-a-proposta-12122026)
8. [Plano completo por fase](#8-plano-completo-por-fase)
9. [Modelagem prevista das camadas (rascunho)](#9-modelagem-prevista-das-camadas-rascunho)
10. [Riscos e como reduzi-los](#10-riscos-e-como-reduzi-los)
11. [Convenções, segurança e LGPD](#11-convenções-segurança-e-lgpd)
12. [Arquivos do projeto](#12-arquivos-do-projeto)
13. [Perguntas para levar ao orientador](#13-perguntas-para-levar-ao-orientador)
14. [Glossário rápido](#14-glossário-rápido)

---

## 1. Visão geral

| Item | Valor |
|---|---|
| Curso | MBA em Data Science e Big Data, UFPR |
| Autor | Everton da Silva Tracz |
| Título de trabalho | *Modelagem de um Data Lake com Dados Públicos da Steam para Previsão do Sucesso de Jogos Digitais* |
| Formato final | Artigo para congresso + apresentação |
| Proposta | **12/12/2026** (faltam 15 dias) |
| Entrega e apresentação | Junho de 2027 |

**Foco principal:** a **modelagem de um data lake completo**, da coleta bruta até tabelas prontas para análise,
usando só dados públicos da Steam e software open source rodando localmente.

**Caso de uso que justifica a arquitetura:** prever, **antes do lançamento**, se um jogo vai ter sucesso.
O modelo de previsão é a "prova" de que o data lake funciona, mas não é o centro do trabalho.

**Diferencial metodológico:** além do teste tradicional com dados históricos, há uma **validação prospectiva**:
o modelo é congelado no início de abril de 2027, faz previsões para jogos que ainda não lançaram
e, em maio, as previsões são comparadas com o que realmente aconteceu.

---

## 2. Arquitetura proposta

### 2.1 Camadas (arquitetura medallion)

```
 Fontes Steam ──► BRONZE ──────────► PRATA ─────────────────► OURO ──────────────► Consumo
 (APIs)          JSON bruto,        modelo normalizado,      features no          ML (LightGBM),
                 sem transformação  tipos corretos,          lançamento +         dashboards
                 particionado       histórico SCD2           modelo estrela       (Superset)
                 por fonte e data   (Spark + Iceberg)        (dbt + Trino)
```

- **Bronze:** guarda a resposta exatamente como veio. Se algo der errado depois, dá para reprocessar tudo.
- **Prata:** limpa, converte tipos (preço em centavos, datas em texto PT, timestamps Unix), separa listas
  em tabelas e mantém o **histórico de mudanças** dos jogos (SCD tipo 2).
- **Ouro:** tabelas pensadas para o uso: uma linha por jogo com as features no momento do lançamento,
  e um modelo estrela para análises e dashboards.

### 2.2 Stack (tudo open source, Docker Compose no Windows + WSL2)

| Função | Ferramenta | Observação |
|---|---|---|
| Ingestão | Python (`requests`) | Já existe (`coletor.py`) |
| Orquestração | Apache Airflow | Substitui o Agendador de Tarefas na Fase 1 |
| Armazenamento S3 | SeaweedFS (alternativa: Garage) | **Não usar MinIO**: a edição comunitária foi arquivada |
| Formato de tabela | Apache Iceberg | Permite *time travel*, evolução de esquema |
| Catálogo de tabelas | Apache Polaris (REST) | |
| Bronze → prata | Apache Spark (PySpark) | |
| Prata → ouro, SCD2 | dbt-core + dbt-trino | SCD2 via `dbt snapshot` |
| Consulta SQL | Trino | |
| Qualidade | dbt tests + Great Expectations | |
| Catálogo e linhagem | OpenMetadata (ou dbt docs, se faltar RAM) | |
| ML | scikit-learn / LightGBM + MLflow | |
| Dashboards | Apache Superset | |
| Metadados | PostgreSQL único | Compartilhado por Airflow, Polaris, MLflow, Superset |

### 2.3 Decisões já tomadas (e por quê)

| Decisão | Motivo |
|---|---|
| Medallion bronze/prata/ouro | Separar dado bruto (reprocessável) de dado tratado e de dado pronto para uso |
| Open source local | Custo zero e reprodutibilidade; mostra domínio da stack |
| **SCD tipo 2** nos atributos dos jogos | Evitar **vazamento de dados**: as features usam só o estado do jogo *antes* do lançamento (ex.: o preço de lançamento, não o preço de hoje com desconto) |
| Treino/teste **por data de lançamento** | Simula a situação real (prever o futuro com o passado). Divisão aleatória inflaria o resultado |
| Validação prospectiva | Prova de que o modelo funciona em jogos que ainda não existiam quando ele foi treinado |

---

## 3. Fontes de dados: o que cada uma traz (testado)

Todas testadas em 27/11/2026 com o **Hades II** (appid 1145350) no notebook `explorar_api_steam.ipynb`.

### 3.1 Quadro geral

| # | Fonte | Chave? | Limite | Status | Frequência ideal |
|---|---|---|---|---|---|
| 1 | `store.steampowered.com/api/appdetails` | Não | ~200 req / 5 min | ✅ Funciona | Diária |
| 2 | `store.steampowered.com/appreviewhistogram/<appid>` | Não | (não documentado) | ✅ Funciona | Diária (tolera até ~29 dias sem coleta) |
| 2b | `store.steampowered.com/appreviews/<appid>?json=1` | Não | | ❌ **Fora do ar** (302 para a home) | |
| 3 | `ISteamUserStats/GetNumberOfCurrentPlayers` | Não | | ✅ Funciona | **De hora em hora** (sem histórico) |
| 4 | SteamSpy `api.php?request=appdetails` | Não | 1 req/s | ✅ Funciona | Diária ou semanal |
| 5 | `IStoreService/GetAppList` | **Sim** (`STEAM_API_KEY`) | | ✅ Funciona | Semanal |
| 6 | Busca da loja `filter=comingsoon` | Não | | ✅ Funciona (frágil) | Diária |

### 3.2 Detalhe de cada fonte

**1. `appdetails`: ficha do jogo na loja**
- Cerca de 40 campos. Os úteis para o projeto: nome, tipo (`game`, `dlc`...), gratuito, desenvolvedoras,
  publishers, preço (`price_overview`, em **centavos**, `cc=br` dá em reais), gêneros, categorias,
  plataformas, data de lançamento (**texto em português**, ex. "25 set. 2025"), `coming_soon`,
  Metacritic, total de recomendações, conquistas, idade mínima, idiomas.
- Também traz muito conteúdo de vitrine (descrições em HTML, imagens, vídeos, requisitos). Fica só na bronze.
- Resultado do teste: R$ 88,99 cheio, R$ 62,29 com 30% de desconto; gêneros Ação, Indie, RPG;
  Windows e Mac; Metacritic 94; 116.785 recomendações; 50 conquistas; 12 anos.
- **Muda com o tempo:** preço, desconto, recomendações, Metacritic, data prevista (para jogos em breve).

**2. `appreviewhistogram`: contagem de reviews (substitui o `appreviews`)**
- `rollups`: positivas e negativas agregadas desde a primeira review (`rollup_type` indica a agregação;
  no Hades II veio **por mês**).
- `recent`: positivas e negativas **por dia nos últimos 30 dias**.
- `start_date` / `end_date`: período coberto.
- Não traz texto nem autor das reviews (o que elimina a questão da LGPD).
- Resultado do teste: 120.054 reviews, 95,0% positivas, de 06/05/2024 a 27/11/2026.
  Pico em mai/2024 (estreia em acesso antecipado, 37 mil) e em set–nov/2025 (lançamento 1.0, ~34 mil).
  Nos últimos dias houve salto de ~20/dia para até 286/dia (provável promoção ou atualização).

**2b. `appreviews`: reviews completas (fora do ar)**
- Trazia texto, idioma, voto, horas jogadas e autor (`author.steamid`, dado pessoal), paginado por `cursor`.
- Desde 27/11/2026 responde **HTTP 302 para a página inicial da loja**, com qualquer jogo, parâmetro
  ou User-Agent. Não é bloqueio por excesso de requisições.
- O notebook tem uma célula que verifica se ele voltou.

**3. `GetNumberOfCurrentPlayers`: jogadores agora**
- Resposta mínima: `{"response": {"player_count": 3851, "result": 1}}`.
- **Não existe histórico** na API: hora não coletada é hora perdida para sempre.

**4. SteamSpy: tags e estimativas (fonte de terceiros, não oficial)**
- JSON plano com 20 campos: faixa de donos (texto, ex. "5,000,000 .. 10,000,000"), positivas/negativas,
  tempo médio e mediano de jogo, jogadores simultâneos, preço, idiomas e **tags de usuário com votos**.
- As tags ("Rogue-like" 522, "Hack and Slash" 480, "Mythology" 436...) são a informação mais rica
  que o `appdetails` não tem.
- São estimativas, não dados oficiais da Valve.

**5. `GetAppList`: catálogo completo**
- Só 4 campos: `appid`, `name`, `last_modified` (Unix), `price_change_number`.
- Paginado: até 50 mil por página, continua com `last_appid`. O teste pediu 1.000 e veio `have_more_results: True`.
- É a **lista mestre** de appids. `last_modified` e `price_change_number` permitem coleta incremental
  (só buscar de novo o que mudou).
- Não traz data de lançamento nem gênero: para isso continua sendo preciso o `appdetails`.

**6. Busca `comingsoon`: jogos em breve**
- Devolve HTML dentro de JSON; os appids são extraídos com expressão regular (`data-ds-appid`).
- Teste: 100 appids em 2 páginas.
- Base da validação prospectiva, mas **frágil**: se o HTML da loja mudar, a extração quebra.

### 3.3 Três formatos diferentes de resposta

| Formato | Fontes |
|---|---|
| JSON aninhado, com HTML em alguns campos | `appdetails` |
| JSON plano | SteamSpy, jogadores, histograma, `GetAppList` |
| HTML dentro de JSON | Busca `comingsoon` |

---

## 4. O que já foi feito, passo a passo

### 4.1 Notebook de exploração (`explorar_api_steam.ipynb`)
1. **Primeira execução (27/11/2026):** 4 das 6 seções funcionaram.
   - `appdetails`, jogadores, SteamSpy e "em breve" ✅.
   - Reviews (`appreviews`) ❌: resposta não era JSON. Investigado: redirecionamento 302 para a home da loja.
   - `GetAppList` ⏭️ pulado por falta de chave.
2. **Investigação do erro de reviews:** testadas variações de parâmetros, outro jogo (CS2), User-Agent
   de navegador e barra no fim da URL. Todas redirecionam. Encontrado o endpoint alternativo `appreviewhistogram`.
3. **Seção 2 reescrita** para usar o histograma: busca, salva na bronze, converte em tabela (mês a mês
   e dia a dia), compara a primeira review com a data de lançamento e verifica se o endpoint antigo voltou.
4. **Chave da API criada** (domínio `localhost`) e guardada na variável de ambiente `STEAM_API_KEY` (32 caracteres).
5. **Segunda execução completa:** as 6 seções rodaram sem erro. Conferido que a chave não aparece em nenhuma
   saída, JSON ou notebook.
6. Saídas salvas em `explorar_api_steam.executado.ipynb`; o original fica sem saídas.

### 4.2 Camada bronze inicial
Os testes já gravaram arquivos em `dados/bronze/`, no formato `<fonte>/dt=<AAAA-MM-DD>/<chave>_<HHMMSS>.json`:
`appdetails`, `applist`, `em_breve`, `jogadores`, `reviews_histograma`, `steamspy`.

### 4.3 Coletor (`coletor.py`): existe, mas **ainda não está agendado**
- Modos: `jogadores` (de hora em hora), `detalhes` (`appdetails` + SteamSpy, diário), `em_breve` (diário,
  acrescenta appids ao `appids.txt`).
- Semente inicial do `appids.txt`: 730 (CS2), 570 (Dota 2), 1145350 (Hades II).
- Salva com envelope `{coletado_em_utc, chave, resposta}`, tem retry e log em `coletor.log`.
- **Falta:** modo `reviews` (histograma), regra de saída de jogos acompanhados, agendamento.

### 4.4 Documentação
- `CLAUDE.md` atualizado: fonte de reviews trocada pelo histograma, observações sobre o acesso antecipado,
  estado do notebook e pendências.

---

## 5. Achados importantes da exploração

1. **Endpoints não documentados mudam sem aviso.** O `appreviews` caiu no próprio dia da exploração.
   Isso reforça três escolhas da arquitetura: guardar o bruto na bronze, ter testes de qualidade e
   monitorar falhas de coleta. Vale citar no artigo.
2. **"Data de lançamento" é ambígua.** O Hades II tem reviews desde 06/05/2024 (acesso antecipado), mas o
   `appdetails` diz lançamento em 25/09/2025 (versão 1.0). A escolha muda o que conta como "antes do lançamento".
3. **Totais de reviews divergem entre fontes:** histograma 120.054 × `recommendations` do `appdetails` 116.785.
4. **O histograma só guarda 30 dias com detalhe diário.** Depois disso, só por mês. Para um alvo baseado
   em "reviews nos primeiros 30 dias", é preciso coletar enquanto o jogo está dentro dessa janela.
5. **Só os jogadores simultâneos exigem coleta contínua.** As demais fontes toleram dias sem coleta.
6. **Muitos campos mudam com o tempo** (preço, desconto, recomendações, tags), justificando o SCD2.
7. **Conversões necessárias na prata:** centavos → reais; datas em texto PT → data; timestamps Unix → data;
   faixa de donos em texto → mínimo e máximo; listas aninhadas → tabelas ponte.

---

## 6. Decisões em aberto

Cada decisão com as opções, os prós e contras e uma sugestão.

### 6.1 Variável-alvo (o que é "sucesso")
| Opção | Prós | Contras |
|---|---|---|
| **A. % de reviews positivas** (com mínimo, ex. ≥ 50 reviews) | Mede qualidade percebida | Exclui jogos pequenos; o mínimo é arbitrário |
| **B. Nº de reviews em 30 dias** | Mede alcance; dado completo cedo | Janela curta pode ser ruidosa |
| **C. Nº de reviews em 90 dias** | Mais estável | Inviabiliza a validação prospectiva: um jogo lançado depois do congelamento (início de abril) só teria resultado em julho, depois da entrega |
| D. Combinação (ex. classe "sucesso" = volume alto **e** % positiva alta) | Mais próxima da ideia intuitiva de sucesso | Mais difícil de justificar o corte |

**Sugestão:** B (30 dias) como alvo principal, em escala log ou em faixas; A como análise complementar.
Com 30 dias, a validação prospectiva aceita lançamentos até meados de abril de 2027 e o resultado sai em maio.

### 6.2 Qual data é o "lançamento"
| Opção | Consequência |
|---|---|
| Data 1.0 (`release_date` do `appdetails`) | Jogos com acesso antecipado chegam ao "lançamento" já com muitas reviews (vazamento) |
| Primeira review / entrada no acesso antecipado | Coerente com "primeira vez à venda", mas o jogo pode mudar muito até a 1.0 |
| Excluir jogos que tiveram acesso antecipado | Mais simples e limpo, mas perde uma parte relevante do mercado |

**Sugestão:** usar a primeira data em que o jogo ficou à venda (acesso antecipado conta como lançamento) e
criar a feature `teve_acesso_antecipado`. Confirmar com o orientador.

### 6.3 Fonte oficial do total de reviews
Histograma (série temporal, mais completo) ou `recommendations` do `appdetails` (só o total atual).
**Sugestão:** histograma, já que é o único com série no tempo.

### 6.4 Onde rodar a coleta (o computador não fica ligado 24h)
| Opção | Custo | Prós | Contras |
|---|---|---|---|
| **GitHub Actions** (repo público) + bucket Cloudflare R2/Backblaze B2 | Grátis | Pronto em uma tarde, sem servidor | Agendamento atrasa ou pula execuções; a Steam pode limitar IPs do GitHub (não testado) |
| VM gratuita (Oracle Always Free, Google e2-micro) | Grátis (pede cartão) | 24h de verdade; Oracle tem RAM para parte da stack | Administração do servidor; Oracle às vezes sem capacidade |
| Servidor da UFPR | Grátis | Institucional, bom para a proposta | Depende de disponibilidade |
| Raspberry Pi / notebook velho | Energia (~poucos R$/mês) | Simples | Quedas de luz/internet viram buracos |
| PC pessoal com Agendador de Tarefas | Grátis | Já funciona | Perde os jogadores simultâneos quando desligado |
| Abrir mão do histórico de jogadores | Grátis | Simplifica | Perde uma feature (de baixo impacto antes do lançamento) |

**Sugestão:** GitHub Actions + Cloudflare R2 agora; o Airflow local lê o bucket na Fase 1.
Plano B: VM Oracle ou servidor da UFPR. Isso muda a frase "rodando localmente" da proposta: confirmar com o orientador.

### 6.5 Quais jogos entram no estudo (população)
A definir:
- Só `type = game` (excluir DLC, trilhas sonoras, demos, ferramentas)?
- Período de lançamentos para treino (ex. 2023 a 2026)?
- Excluir jogos gratuitos (a dinâmica de reviews é diferente)?
- Mínimo de dados antes do lançamento (ex. ter página na loja há pelo menos X dias)?

**Ponto crítico:** para jogos **já lançados** (base de treino) não existe histórico do estado antes do
lançamento: a coleta só começou agora. O SCD2 só terá histórico real para os jogos "em breve" acompanhados
de agora em diante. Para o treino histórico, usar só atributos que não mudam ou mudam pouco
(gêneros, desenvolvedora, publisher, plataformas, preço de lançamento) e deixar isso explícito como limitação.

### 6.6 Regra de saída do `appids.txt`
Hoje o `em_breve` só acrescenta jogos e nunca remove. Com o tempo, a coleta diária do `appdetails`
(~3–4 s por jogo por causa do limite) fica lenta: 1.000 jogos ≈ 1 hora.
**Sugestão:** acompanhar cada jogo até 90 dias após o lançamento e então movê-lo para uma lista de arquivados.

### 6.7 Outras escolhas da stack
- **SeaweedFS ou Garage** como S3 local: decidir na Fase 1, testando os dois com Iceberg.
- **OpenMetadata ou dbt docs**: OpenMetadata pede bastante RAM; decidir conforme a máquina.
- **Envelope no notebook:** o notebook salva o JSON sem o envelope `{coletado_em_utc, chave, resposta}`
  que o coletor usa. Padronizar (o notebook é só exploração, mas a bronze deveria ter um formato só).

---

## 7. Próximos passos imediatos (até a proposta, 12/12/2026)

- [ ] **Incluir o modo `reviews` (histograma) no `coletor.py`.** Urgente: os dados diários só ficam disponíveis por 30 dias.
- [ ] **Decidir onde a coleta roda** (seção 6.4) e colocar para funcionar.
- [ ] Definir a regra de saída do `appids.txt` (seção 6.6).
- [ ] Padronizar o envelope da bronze no notebook.
- [ ] Levar as decisões da seção 6 ao orientador (perguntas na seção 13).
- [ ] Revisão bibliográfica inicial: previsão de sucesso de jogos, data lakes/lakehouse, medallion, SCD2, vazamento de dados.
- [ ] **Escrever a proposta**, usando este resumo, as saídas do notebook e a seção 5 (achados).

---

## 8. Plano completo por fase

### Fase 0: Proposta (até 12/12/2026)
Exploração das APIs ✅ · coletor mínimo (falta reviews e agendamento) · proposta escrita.

### Fase 1: Infraestrutura e bronze (dez/2026 a jan/2027)
- Docker Compose com SeaweedFS (ou Garage), PostgreSQL e Airflow.
- Coletor vira DAGs no Airflow (uma por fonte), gravando no S3.
- Backfill: catálogo completo (`GetAppList`), `appdetails` e histograma dos jogos do período de estudo.
- Monitoramento de falhas de coleta (alerta quando uma fonte para de responder, como aconteceu com `appreviews`).
- Revisão bibliográfica.

### Fase 2: Prata (fev/2027)
- Spark + Iceberg + Polaris + Trino funcionando juntos.
- Jobs bronze → prata: limpeza, tipos, tabelas ponte, deduplicação.
- SCD2 com `dbt snapshot` sobre os atributos dos jogos.
- Testes de qualidade (dbt tests, Great Expectations): chaves únicas, nulos, faixas de valores, frescor.

### Fase 3: Ouro (mar/2027)
- Tabela de features "no lançamento" (uma linha por jogo, só com dados de antes da data de lançamento).
- Modelo estrela para análises.
- Dashboards no Superset; linhagem no OpenMetadata ou dbt docs.

### Fase 4: Modelo (mar a abr/2027)
- Baseline simples (ex. média por gênero, regressão linear/logística).
- LightGBM; registro de experimentos no MLflow.
- Divisão treino/teste por data de lançamento.
- **Início de abril/2027: modelo congelado** e previsões registradas para os jogos "em breve".

### Fase 5: Validação e artigo (mai/2027)
- Coletar o resultado real dos jogos previstos; comparar previsto × real.
- Escrever o artigo e os slides.

### Fase 6: Fechamento (jun/2027)
Revisão com o orientador, entrega e apresentação.

### Linha do tempo da validação prospectiva (com alvo de 30 dias)
```
dez/2026 ──── jan ──── fev ──── mar ──── início abr ──── meados abr ──── mai/2027
   acompanhar jogos "em breve" (coleta diária)    │ modelo        │ último         │ comparar
                                                  │ congelado +   │ lançamento     │ previsto × real
                                                  │ previsões     │ que dá tempo   │
```

---

## 9. Modelagem prevista das camadas (rascunho)

*Proposta inicial, a refinar na Fase 2.*

### Prata
| Tabela | Grão | Origem |
|---|---|---|
| `jogo` (SCD2) | um registro por jogo e por versão dos atributos (`valido_de`, `valido_ate`) | `appdetails` |
| `jogo_genero`, `jogo_categoria` | jogo × gênero/categoria | `appdetails` |
| `jogo_tag` | jogo × tag × data (com votos) | SteamSpy |
| `desenvolvedora`, `publisher` + pontes | | `appdetails` |
| `preco_diario` | jogo × dia | `appdetails` |
| `reviews_diarias` | jogo × dia (positivas, negativas) | histograma (`recent`) |
| `reviews_mensais` | jogo × mês | histograma (`rollups`) |
| `jogadores_hora` | jogo × hora | `GetNumberOfCurrentPlayers` |
| `catalogo` | jogo | `GetAppList` |
| `em_breve_observado` | jogo × dia em que apareceu na lista | busca `comingsoon` |

### Ouro
- **`features_lancamento`:** uma linha por jogo com features calculadas só com dados de antes do lançamento,
  por exemplo: gêneros, tags, preço de lançamento, plataformas, idiomas, histórico da desenvolvedora
  (nº de jogos e média de reviews anteriores), dias na lista "em breve", mês de lançamento, teve acesso
  antecipado. Mais a variável-alvo.
- **Modelo estrela:** fato de reviews e de jogadores por dia, com dimensões jogo (SCD2), data, gênero,
  desenvolvedora e publisher.

---

## 10. Riscos e como reduzi-los

| Risco | Impacto | Mitigação |
|---|---|---|
| Endpoint muda ou cai (já aconteceu) | Perda de dados | Bronze guarda o bruto; alertas de falha; fontes alternativas documentadas |
| Buracos na coleta (PC desligado, Actions pulando) | Séries incompletas | Coleta fora do PC; o histograma permite recuperar até 29 dias |
| Limite de requisições da loja | Coleta lenta | Pausas, retry com espera, coleta incremental, regra de saída de jogos |
| Falta de histórico pré-lançamento para jogos antigos | Features pobres no treino | Usar atributos estáveis; documentar a limitação; o SCD2 resolve para jogos novos |
| Janela prospectiva curta: com alvo de 30 dias, só entram jogos lançados entre o congelamento (início de abril) e meados/fim de abril | Poucos jogos para validar | Acompanhar muitos jogos "em breve" desde já; avaliar congelar o modelo mais cedo (ex. meados de março) ou comparar no fim de maio |
| RAM insuficiente para a stack inteira | Ambiente não sobe | Subir serviços por fase; dbt docs no lugar do OpenMetadata |
| Mudança no HTML da busca "em breve" | Lista de jogos para de crescer | Teste que alerta quando a extração devolve zero appids |
| Vazamento da chave da API | Uso indevido | Variável de ambiente / *secret*; nunca em arquivo; revogar se vazar |

---

## 11. Convenções, segurança e LGPD

- **Bronze:** `dados/bronze/<fonte>/dt=<AAAA-MM-DD>/<chave>_<HHMMSS>.json`, resposta sem transformação,
  com envelope `{coletado_em_utc, chave, resposta}`.
- **Nunca commitar** a chave da API nem a pasta `dados/` (já estão no `.gitignore`).
- **Chave da API:** guardada na variável de ambiente `STEAM_API_KEY` (comando `setx`); em nuvem, como *secret*.
  Se vazar, revogar em steamcommunity.com/dev/apikey.
- **LGPD:** `author.steamid` (nas reviews completas) é dado pessoal: descartar ou aplicar hash na prata.
  O histograma, usado hoje, não traz dados pessoais.
- Código, comentários e documentação em português.

---

## 12. Arquivos do projeto

| Arquivo | Conteúdo |
|---|---|
| `CLAUDE.md` | Decisões, stack, fontes, convenções e cronograma (referência curta) |
| `RESUMO_DO_PROJETO.md` | Este documento |
| `explorar_api_steam.ipynb` | Notebook de exploração (sem saídas) |
| `explorar_api_steam.executado.ipynb` | O mesmo notebook com as saídas de 27/11/2026 |
| `coletor.py` | Coletor mínimo (`jogadores`, `detalhes`, `em_breve`) |
| `appids.txt` | Jogos acompanhados (criado na primeira execução do coletor) |
| `dados/bronze/` | JSON brutos coletados (não versionado) |
| `.gitignore` | Ignora `dados/`, `.env`, logs, caches |

---

## 13. Perguntas para levar ao orientador

1. O foco "modelagem do data lake, com previsão como caso de uso" está adequado para o artigo?
2. Variável-alvo: volume de reviews em 30 dias, % positivas, ou combinação?
3. Acesso antecipado conta como lançamento?
4. Coletar na nuvem gratuita (GitHub Actions / VM) e processar localmente é aceitável, ou a proposta deve
   ficar 100% local? A UFPR tem algum servidor disponível?
5. Como tratar a falta de histórico pré-lançamento para os jogos já lançados (base de treino)?
6. A queda do endpoint `appreviews` pode ser usada no artigo como exemplo real de por que a camada bronze importa?
7. Congresso-alvo do artigo e formato exigido (páginas, template).

---

## 14. Glossário rápido

| Termo | Significado |
|---|---|
| Data lake | Repositório que guarda dados brutos e tratados em arquivos, em vez de só em um banco |
| Medallion | Organização em camadas bronze (bruto), prata (tratado), ouro (pronto para uso) |
| Iceberg | Formato de tabela sobre arquivos que dá transações, versões e *time travel* |
| SCD tipo 2 | Forma de guardar o histórico: cada mudança vira uma nova linha com datas de validade |
| Vazamento de dados | Usar no treino informação que não existiria no momento da previsão |
| Validação prospectiva | Prever eventos futuros reais e conferir depois, em vez de testar só com o passado |
| Backfill | Coleta retroativa de dados históricos |
| appid | Identificador numérico de um jogo na Steam (aparece na URL da loja) |
