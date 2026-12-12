"""
Coletor da camada bronze do TCC (data lakehouse Steam).

Salva as respostas brutas das fontes, sem nenhuma transformação, em arquivos JSON Lines:
uma linha por consulta, com o envelope {coletado_em_utc, chave, resposta}, e um arquivo
por fonte e por execução (em partes de até 500 linhas):

    bronze/<fonte>/dt=<AAAA-MM-DD>/<HHMMSS>_parte<N>.jsonl

Juntar as consultas num único arquivo reduz as gravações no storage (o plano gratuito do
Cloudflare R2 cobre 1 milhão de gravações por mês) e evita milhões de arquivos minúsculos,
que deixariam o Spark lento na camada prata.

Uso:
    python coletor.py jogadores   # até 3 vezes por dia (uma por janela de 8 horas, em UTC)
    python coletor.py diaria      # uma vez por dia: em_breve, detalhes e reviews, nessa ordem
    python coletor.py em_breve | detalhes | reviews   # cada etapa da diária isoladamente

Os modos "jogadores" e "diaria" são idempotentes por período: se já houve uma coleta bem-sucedida
na mesma janela de 8 horas (jogadores) ou no mesmo dia (diaria), a execução termina sem coletar.
Assim o agendador pode disparar várias vezes (ele atrasa e descarta execuções) sem duplicar dados.
Use --forcar para coletar mesmo assim.

Jogos acompanhados (controle/jogos.json):
    - entram pela busca "em breve";
    - são marcados como lançados no primeiro dia em que o appdetails informa coming_soon = false
      (data aproximada do lançamento, com precisão de um dia; a data oficial vem do appdetails);
    - saem do acompanhamento DIAS_APOS_LANCAMENTO dias depois de lançados.
O que cada fonte coleta:
    - appdetails: todos os jogos acompanhados, todo dia (base do histórico SCD2);
    - SteamSpy: no máximo uma vez a cada DIAS_ENTRE_STEAMSPY dias por jogo (tags mudam devagar);
    - histograma de reviews e jogadores: só jogos já lançados (antes disso são sempre zero).

Onde os dados são gravados:
    - Sem configuração: na pasta local dados/.
    - Com S3_BUCKET, AWS_ACCESS_KEY_ID e AWS_SECRET_ACCESS_KEY (e S3_ENDPOINT para provedores que
      não são a AWS, como Cloudflare R2 ou SeaweedFS): no bucket, com as mesmas chaves.

Código de saída 1 quando uma fonte falha por inteiro (todas as requisições falharam ou a busca
"em breve" não extraiu nenhum appid), para o GitHub Actions marcar a execução como falha.
"""
import json
import os
import re
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import requests

BASE = Path(__file__).resolve().parent
CHAVE_JOGOS = "controle/jogos.json"
CHAVE_APPIDS_ANTIGO = "controle/appids.txt"        # formato anterior, migrado automaticamente
CHAVE_EXECUCOES = "controle/ultimas_execucoes.json"
APPIDS_INICIAIS = ["730", "570", "1145350"]         # CS2, Dota 2, Hades II: semente para testes

DIAS_APOS_LANCAMENTO = 90     # alvo usa 30 dias; 90 dá margem para análises de 90 dias
DIAS_ENTRE_STEAMSPY = 7
HORAS_POR_JANELA = 8          # jogadores: janelas 00-08, 08-16 e 16-24 UTC
LINHAS_POR_PARTE = 500

sessao = requests.Session()
sessao.headers["User-Agent"] = "tcc-ufpr-steam-datalake (estudo academico)"


# ---------------------------------------------------------------- armazenamento

class ArmazenamentoLocal:
    """Grava em dados/ dentro da pasta do projeto."""

    def __init__(self, raiz):
        self.raiz = Path(raiz)

    def descricao(self):
        return f"pasta local {self.raiz}"

    def gravar(self, chave, texto):
        caminho = self.raiz / chave
        caminho.parent.mkdir(parents=True, exist_ok=True)
        caminho.write_text(texto, encoding="utf-8")

    def ler(self, chave):
        caminho = self.raiz / chave
        return caminho.read_text(encoding="utf-8") if caminho.exists() else None


class ArmazenamentoS3:
    """Grava num bucket compatível com S3 (AWS, Cloudflare R2, Backblaze B2, SeaweedFS...)."""

    def __init__(self, bucket, endpoint=None, regiao=None):
        import boto3  # só é necessário quando se usa S3
        from botocore.config import Config
        self.bucket = bucket
        self.endpoint = endpoint
        # Desde o boto3 1.36 o cliente envia checksums por padrão, o que alguns provedores
        # compatíveis com S3 (como o Cloudflare R2) recusam. "when_required" volta ao comportamento antigo.
        config = Config(request_checksum_calculation="when_required",
                        response_checksum_validation="when_required",
                        retries={"max_attempts": 5, "mode": "standard"})
        self.cliente = boto3.client("s3", endpoint_url=endpoint or None,
                                    region_name=regiao or "auto", config=config)

    def descricao(self):
        return f"bucket s3://{self.bucket}" + (f" em {self.endpoint}" if self.endpoint else "")

    def gravar(self, chave, texto):
        tipo = {".json": "application/json", ".jsonl": "application/x-ndjson"}.get(
            Path(chave).suffix, "text/plain")
        self.cliente.put_object(Bucket=self.bucket, Key=chave, Body=texto.encode("utf-8"),
                                ContentType=tipo)

    def ler(self, chave):
        try:
            obj = self.cliente.get_object(Bucket=self.bucket, Key=chave)
        except self.cliente.exceptions.NoSuchKey:
            return None
        return obj["Body"].read().decode("utf-8")


def normalizar_endpoint(endpoint, bucket):
    """Corrige os erros mais comuns ao copiar o endpoint do painel do provedor:
    espaços ou quebra de linha nas pontas, falta do https:// e o nome do bucket no fim."""
    endpoint = (endpoint or "").strip()
    if not endpoint:
        return None
    if "://" not in endpoint:
        endpoint = "https://" + endpoint
    endpoint = endpoint.rstrip("/")
    if endpoint.endswith("/" + bucket):
        endpoint = endpoint[: -len(bucket) - 1]
    return endpoint


def criar_armazenamento():
    bucket = (os.getenv("S3_BUCKET") or "").strip()
    if not bucket:
        return ArmazenamentoLocal(BASE / "dados")
    # Chaves com espaço ou quebra de linha no fim fazem a assinatura das requisições falhar
    for var in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        if os.getenv(var):
            os.environ[var] = os.environ[var].strip()
    endpoint = normalizar_endpoint(os.getenv("S3_ENDPOINT"), bucket)
    try:
        return ArmazenamentoS3(bucket, endpoint, (os.getenv("S3_REGIAO") or "").strip())
    except ValueError as e:
        # O valor não é exibido de propósito: no Actions ele vem de um secret.
        # Só características que ajudam a achar o erro sem revelar o endereço.
        bruto = os.getenv("S3_ENDPOINT") or ""
        sys.exit(
            f"S3_ENDPOINT inválido ({e.__class__.__name__}). Formato esperado: "
            "https://<id-da-conta>.r2.cloudflarestorage.com\n"
            f"  diagnóstico: {len(bruto)} caracteres; "
            f"começa com https:// = {endpoint.startswith('https://')}; "
            f"'://' aparece {endpoint.count('://')} vez(es); "
            f"termina em .r2.cloudflarestorage.com = {endpoint.endswith('.r2.cloudflarestorage.com')}; "
            f"tem espaço no meio = {' ' in endpoint}; "
            f"tem barra depois do domínio = {'/' in endpoint.split('://', 1)[-1]}; "
            f"só caracteres comuns = {all(c.isalnum() or c in ':/.-_' for c in endpoint)}")


armazenamento = None  # definido em main()
linhas_gravadas = 0   # total de respostas gravadas nesta execução


# ---------------------------------------------------------------- utilidades

def agora_utc():
    return datetime.now(timezone.utc)


def hoje_utc():
    return agora_utc().date()


def log(msg):
    linha = f"{datetime.now():%Y-%m-%d %H:%M:%S} {msg}"
    print(linha, flush=True)
    if isinstance(armazenamento, ArmazenamentoLocal):
        with (BASE / "coletor.log").open("a", encoding="utf-8") as f:
            f.write(linha + "\n")


def get_json(url, params=None, tentativas=4, pausa=1.5):
    """GET com retry. Devolve None se não conseguir um JSON válido."""
    for i in range(tentativas):
        try:
            r = sessao.get(url, params=params, timeout=30)
        except requests.RequestException as e:
            log(f"erro de rede: {e}")
            time.sleep(pausa * (2 ** (i + 1)))
            continue
        if r.status_code == 200:
            time.sleep(pausa)
            try:
                return r.json()
            except ValueError:
                # Foi o que aconteceu com o endpoint appreviews: 200 com HTML no lugar do JSON
                log(f"resposta não é JSON ({r.headers.get('content-type')}) em {r.url}")
                return None
        if r.status_code in (429, 500, 502, 503):
            time.sleep(pausa * (2 ** (i + 1)))
            continue
        log(f"HTTP {r.status_code} em {url}")
        return None
    log(f"desisti depois de {tentativas} tentativas: {url}")
    return None


class LoteBronze:
    """Acumula as respostas de uma fonte e grava em arquivos JSON Lines na camada bronze.
    Grava a cada LINHAS_POR_PARTE linhas, para não perder tudo se a execução cair no meio."""

    def __init__(self, fonte):
        self.fonte = fonte
        self.inicio = agora_utc()
        self.linhas = []
        self.parte = 0
        self.total = 0

    def adicionar(self, chave, resposta):
        registro = {"coletado_em_utc": agora_utc().isoformat(), "chave": str(chave), "resposta": resposta}
        self.linhas.append(json.dumps(registro, ensure_ascii=False))
        self.total += 1
        global linhas_gravadas
        linhas_gravadas += 1
        if len(self.linhas) >= LINHAS_POR_PARTE:
            self.gravar()

    def gravar(self):
        if not self.linhas:
            return
        chave = (f"bronze/{self.fonte}/dt={self.inicio:%Y-%m-%d}/"
                 f"{self.inicio:%H%M%S}_parte{self.parte:03d}.jsonl")
        armazenamento.gravar(chave, "\n".join(self.linhas) + "\n")
        self.linhas = []
        self.parte += 1


# ---------------------------------------------------------------- controle

def ler_json_controle(chave, padrao):
    texto = armazenamento.ler(chave)
    return json.loads(texto) if texto else padrao


def gravar_json_controle(chave, dados):
    armazenamento.gravar(chave, json.dumps(dados, ensure_ascii=False, indent=1, sort_keys=True))


def ler_jogos():
    """Dicionário appid -> {incluido_em, lancado_detectado_em, arquivado_em, steamspy_em}."""
    jogos = ler_json_controle(CHAVE_JOGOS, None)
    if jogos is not None:
        return jogos
    # Migração do formato antigo (uma lista de appids em texto)
    texto = armazenamento.ler(CHAVE_APPIDS_ANTIGO)
    appids = [a for a in (texto or "").split() if a.isdigit()] or APPIDS_INICIAIS
    hoje = hoje_utc().isoformat()
    jogos = {a: {"incluido_em": hoje} for a in dict.fromkeys(appids)}
    log(f"controle: criado {CHAVE_JOGOS} com {len(jogos)} jogos")
    gravar_json_controle(CHAVE_JOGOS, jogos)
    return jogos


def ativos(jogos):
    return [a for a, j in jogos.items() if not j.get("arquivado_em")]


def lancados(jogos):
    return [a for a in ativos(jogos) if jogos[a].get("lancado_detectado_em")]


def janela_atual():
    """Identifica a janela de coleta de jogadores, ex. '2026-12-11/1' (08h-16h UTC)."""
    t = agora_utc()
    return f"{t:%Y-%m-%d}/{t.hour // HORAS_POR_JANELA}"


def ja_coletado(modo, periodo):
    return ler_json_controle(CHAVE_EXECUCOES, {}).get(modo) == periodo


def registrar_coleta(modo, periodo):
    execucoes = ler_json_controle(CHAVE_EXECUCOES, {})
    execucoes[modo] = periodo
    execucoes[f"{modo}_concluida_em_utc"] = agora_utc().isoformat()
    gravar_json_controle(CHAVE_EXECUCOES, execucoes)


def conferir(fonte, ok, total):
    """Registra o resultado e devolve False se a fonte falhou por inteiro."""
    log(f"{fonte}: {ok}/{total} ok")
    return total == 0 or ok > 0


# ---------------------------------------------------------------- coletas

def coletar_jogadores():
    jogos = ler_jogos()
    appids = lancados(jogos)
    lote, ok = LoteBronze("jogadores"), 0
    for appid in appids:
        r = get_json("https://api.steampowered.com/ISteamUserStats/GetNumberOfCurrentPlayers/v1/",
                     {"appid": appid}, pausa=0.5)
        if r is not None:
            lote.adicionar(appid, r)
            ok += 1
    lote.gravar()
    return conferir("jogadores", ok, len(appids))


def coletar_em_breve(paginas=4, por_pagina=50):
    lote, novos = LoteBronze("em_breve"), []
    for i in range(paginas):
        r = get_json("https://store.steampowered.com/search/results/",
                     {"filter": "comingsoon", "infinite": 1, "json": 1,
                      "start": i * por_pagina, "count": por_pagina, "cc": "br"})
        if r is None:
            continue
        lote.adicionar(f"pagina{i}", r)
        novos += re.findall(r'data-ds-appid="(\d+)"', r.get("results_html", ""))
    lote.gravar()
    jogos, hoje = ler_jogos(), hoje_utc().isoformat()
    adicionados = [a for a in dict.fromkeys(novos) if a not in jogos]
    for a in adicionados:
        jogos[a] = {"incluido_em": hoje}
    gravar_json_controle(CHAVE_JOGOS, jogos)
    log(f"em_breve: {len(set(novos))} na lista, {len(adicionados)} novos, {len(ativos(jogos))} acompanhados")
    if not novos:
        log("em_breve: nenhum appid extraído. O HTML da busca pode ter mudado.")
        return False
    return True


def coletar_detalhes():
    """appdetails de todos os jogos ativos (todo dia) e SteamSpy a cada DIAS_ENTRE_STEAMSPY dias.
    Atualiza o controle: marca lançamentos e arquiva jogos lançados há mais de DIAS_APOS_LANCAMENTO dias."""
    jogos, hoje = ler_jogos(), hoje_utc()
    appids = ativos(jogos)
    loja, spy = LoteBronze("appdetails"), LoteBronze("steamspy")
    ok_loja = ok_spy = tentativas_spy = 0
    for appid in appids:
        info = jogos[appid]
        r = get_json("https://store.steampowered.com/api/appdetails",
                     {"appids": appid, "cc": "br", "l": "portuguese"})
        if r is not None:
            loja.adicionar(appid, r)
            ok_loja += 1
            dados = (r.get(str(appid)) or {}).get("data") or {}
            em_breve = (dados.get("release_date") or {}).get("coming_soon")
            if em_breve is False and not info.get("lancado_detectado_em"):
                info["lancado_detectado_em"] = hoje.isoformat()

        ultimo_spy = info.get("steamspy_em")
        if not ultimo_spy or (hoje - date.fromisoformat(ultimo_spy)).days >= DIAS_ENTRE_STEAMSPY:
            tentativas_spy += 1
            s = get_json("https://steamspy.com/api.php",
                         {"request": "appdetails", "appid": appid}, pausa=1.1)
            if s is not None:
                spy.adicionar(appid, s)
                info["steamspy_em"] = hoje.isoformat()
                ok_spy += 1
    loja.gravar()
    spy.gravar()

    arquivados = 0
    for info in jogos.values():
        lancado = info.get("lancado_detectado_em")
        if lancado and not info.get("arquivado_em") and \
                (hoje - date.fromisoformat(lancado)).days > DIAS_APOS_LANCAMENTO:
            info["arquivado_em"] = hoje.isoformat()
            arquivados += 1
    gravar_json_controle(CHAVE_JOGOS, jogos)
    log(f"controle: {len(lancados(jogos))} lançados, {len(ativos(jogos)) - len(lancados(jogos))} em breve, "
        f"{arquivados} arquivados hoje")

    # SteamSpy é fonte de terceiros: a falha dele é registrada, mas não derruba a coleta
    conferir("steamspy", ok_spy, tentativas_spy)
    return conferir("appdetails", ok_loja, len(appids))


def coletar_reviews():
    """Histograma de reviews dos jogos lançados. Os últimos 30 dias vêm dia a dia, então
    uma coleta diária (ou até a cada poucos dias) basta para não perder a série diária."""
    appids = lancados(ler_jogos())
    lote, ok = LoteBronze("reviews_histograma"), 0
    for appid in appids:
        r = get_json(f"https://store.steampowered.com/appreviewhistogram/{appid}",
                     {"l": "portuguese", "review_score_preference": 0})
        if r is not None:
            lote.adicionar(appid, r)
            ok += 1
    lote.gravar()
    return conferir("reviews_histograma", ok, len(appids))


def coletar_diaria():
    # Roda as três mesmo que uma falhe; o resultado final só é ok se todas forem
    resultados = [coletar_em_breve(), coletar_detalhes(), coletar_reviews()]
    return all(resultados)


# Modos com controle de período: (função, como calcular o período)
PERIODICOS = {
    "jogadores": (coletar_jogadores, janela_atual),
    "diaria": (coletar_diaria, lambda: hoje_utc().isoformat()),
}
AVULSOS = {
    "em_breve": coletar_em_breve,
    "detalhes": coletar_detalhes,
    "reviews": coletar_reviews,
}


def main():
    global armazenamento
    args = [a for a in sys.argv[1:] if a != "--forcar"]
    forcar = "--forcar" in sys.argv[1:]
    if len(args) != 1 or args[0] not in {**PERIODICOS, **AVULSOS}:
        print(__doc__)
        sys.exit(2)
    modo = args[0]
    armazenamento = criar_armazenamento()
    log(f"modo {modo}, gravando em {armazenamento.descricao()}")

    if modo in PERIODICOS:
        funcao, periodo_de = PERIODICOS[modo]
        periodo = periodo_de()
        if not forcar and ja_coletado(modo, periodo):
            log(f"{modo}: já coletado no período {periodo}; nada a fazer")
            sys.exit(0)
        sucesso = funcao()
        # Só marca o período como coletado se algo foi de fato gravado: sem jogos lançados,
        # por exemplo, o próximo disparo da mesma janela deve tentar de novo
        if sucesso and linhas_gravadas > 0:
            registrar_coleta(modo, periodo)
    else:
        sucesso = AVULSOS[modo]()
    sys.exit(0 if sucesso else 1)


if __name__ == "__main__":
    main()
