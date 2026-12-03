"""
Coletor da Fase 0 do TCC (data lake Steam).

Salva o JSON bruto de cada fonte na camada bronze, sem nenhuma transformação,
no caminho bronze/<fonte>/dt=<AAAA-MM-DD>/<chave>_<HHMMSS>.json, com o envelope
{coletado_em_utc, chave, resposta}. Na Fase 1 este script vira DAGs no Airflow.

Uso:
    python coletor.py jogadores   # de hora em hora
    python coletor.py em_breve    # uma vez por dia (atualiza a lista de jogos acompanhados)
    python coletor.py detalhes    # uma vez por dia (appdetails + SteamSpy)
    python coletor.py reviews     # uma vez por dia (histograma de reviews)
    python coletor.py diaria      # em_breve, detalhes e reviews, nessa ordem

Onde os dados são gravados:
    - Sem configuração: na pasta local dados/ (dados/bronze/... e dados/controle/appids.txt).
    - Com as variáveis S3_BUCKET, AWS_ACCESS_KEY_ID e AWS_SECRET_ACCESS_KEY (e S3_ENDPOINT
      para provedores que não são a AWS, como Cloudflare R2, Backblaze B2 ou SeaweedFS):
      no bucket, com as mesmas chaves (bronze/... e controle/appids.txt).

Os jogos acompanhados ficam em controle/appids.txt (um appid por linha).

Código de saída 1 quando uma fonte falha por inteiro (todas as requisições falharam ou a
busca "em breve" não extraiu nenhum appid), para o GitHub Actions marcar a execução como falha.
"""
import json
import os
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

BASE = Path(__file__).resolve().parent
CHAVE_APPIDS = "controle/appids.txt"
APPIDS_INICIAIS = ["730", "570", "1145350"]  # CS2, Dota 2, Hades II: semente para testes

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
        self.cliente.put_object(Bucket=self.bucket, Key=chave, Body=texto.encode("utf-8"),
                                ContentType="application/json" if chave.endswith(".json") else "text/plain")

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


# ---------------------------------------------------------------- utilidades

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


def salvar_bronze(fonte, chave, dados):
    agora = datetime.now(timezone.utc)
    registro = {"coletado_em_utc": agora.isoformat(), "chave": str(chave), "resposta": dados}
    armazenamento.gravar(f"bronze/{fonte}/dt={agora:%Y-%m-%d}/{chave}_{agora:%H%M%S}.json",
                         json.dumps(registro, ensure_ascii=False))


def ler_appids():
    texto = armazenamento.ler(CHAVE_APPIDS)
    if texto is None:
        gravar_appids(APPIDS_INICIAIS)
        return list(APPIDS_INICIAIS)
    return list(dict.fromkeys(a for a in texto.split() if a.isdigit()))


def gravar_appids(appids):
    armazenamento.gravar(CHAVE_APPIDS, "\n".join(appids) + "\n")


def conferir(fonte, ok, total):
    """Registra o resultado e devolve False se a fonte falhou por inteiro."""
    log(f"{fonte}: {ok}/{total} ok")
    return total == 0 or ok > 0


# ---------------------------------------------------------------- coletas

def coletar_jogadores():
    appids, ok = ler_appids(), 0
    for appid in appids:
        r = get_json("https://api.steampowered.com/ISteamUserStats/GetNumberOfCurrentPlayers/v1/",
                     {"appid": appid}, pausa=0.5)
        if r is not None:
            salvar_bronze("jogadores", appid, r)
            ok += 1
    return conferir("jogadores", ok, len(appids))


def coletar_detalhes():
    appids, ok_loja, ok_spy = ler_appids(), 0, 0
    for appid in appids:
        r = get_json("https://store.steampowered.com/api/appdetails",
                     {"appids": appid, "cc": "br", "l": "portuguese"})
        if r is not None:
            salvar_bronze("appdetails", appid, r)
            ok_loja += 1
        s = get_json("https://steamspy.com/api.php",
                     {"request": "appdetails", "appid": appid}, pausa=1.1)
        if s is not None:
            salvar_bronze("steamspy", appid, s)
            ok_spy += 1
    # SteamSpy é fonte de terceiros: a falha dele é registrada, mas não derruba a coleta
    conferir("steamspy", ok_spy, len(appids))
    return conferir("appdetails", ok_loja, len(appids))


def coletar_reviews():
    """Histograma de reviews. Os últimos 30 dias vêm dia a dia, então uma coleta diária
    (ou até a cada poucos dias) basta para não perder a série diária."""
    appids, ok = ler_appids(), 0
    for appid in appids:
        r = get_json(f"https://store.steampowered.com/appreviewhistogram/{appid}",
                     {"l": "portuguese", "review_score_preference": 0})
        if r is not None:
            salvar_bronze("reviews_histograma", appid, r)
            ok += 1
    return conferir("reviews_histograma", ok, len(appids))


def coletar_em_breve(paginas=4, por_pagina=50):
    novos = []
    for i in range(paginas):
        r = get_json("https://store.steampowered.com/search/results/",
                     {"filter": "comingsoon", "infinite": 1, "json": 1,
                      "start": i * por_pagina, "count": por_pagina, "cc": "br"})
        if r is None:
            continue
        salvar_bronze("em_breve", f"pagina{i}", r)
        novos += re.findall(r'data-ds-appid="(\d+)"', r.get("results_html", ""))
    atuais = ler_appids()
    todos = list(dict.fromkeys(atuais + novos))
    gravar_appids(todos)
    log(f"em_breve: {len(set(novos))} na lista, {len(todos) - len(atuais)} novos, {len(todos)} acompanhados")
    if not novos:
        log("em_breve: nenhum appid extraído. O HTML da busca pode ter mudado.")
        return False
    return True


def coletar_diaria():
    # Roda as três mesmo que uma falhe; o resultado final só é ok se todas forem
    resultados = [coletar_em_breve(), coletar_detalhes(), coletar_reviews()]
    return all(resultados)


MODOS = {
    "jogadores": coletar_jogadores,
    "em_breve": coletar_em_breve,
    "detalhes": coletar_detalhes,
    "reviews": coletar_reviews,
    "diaria": coletar_diaria,
}


def main():
    global armazenamento
    if len(sys.argv) != 2 or sys.argv[1] not in MODOS:
        print(__doc__)
        sys.exit(2)
    armazenamento = criar_armazenamento()
    log(f"modo {sys.argv[1]}, gravando em {armazenamento.descricao()}")
    sucesso = MODOS[sys.argv[1]]()
    sys.exit(0 if sucesso else 1)


if __name__ == "__main__":
    main()
