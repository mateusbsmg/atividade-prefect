"""
flows/coleta.py - pipeline de coleta climatica da Calango Agro.

Para cada municipio da carteira (uma unica vez, mesmo com varias apolices),
busca em paralelo (.map) a chuva acumulada/prevista (Open-Meteo) e a
temperatura atual nas duas fontes (Open-Meteo + OpenWeatherMap), marca
municipios suspeitos (temperaturas divergindo mais de 3 C) e persiste o
resultado do dia no Postgres, identificado por data_referencia, para
qualquer worker (inclusive o da indenizacao) ler depois.

Nao chama o flow de indenizacao diretamente: s0 grava a data_referencia
numa Prefect Variable (dado pequeno) e termina. Uma Automation (ver
scripts/criar_automation.py), configurada para reagir ao estado Completed
deste deployment, dispara o deployment de indenizacao.
"""

import os
from datetime import date, datetime, timedelta, timezone

import pandas as pd
import psycopg
import requests
from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret
from prefect.variables import Variable

CARTEIRA_CSV = os.environ.get("CARTEIRA_CSV", "/opt/prefect/carteira.csv")
DB_DSN = os.environ.get("CALANGO_DB_DSN", "postgresql://calango:calango@postgres:5432/calango_agro")
LIMIAR_DIVERGENCIA_TEMP = 3.0
LIMIAR_FALHA_COLETA = 0.20  # 20%
HTTP_TIMEOUT = float(os.environ.get("HTTP_TIMEOUT_SECONDS", "10"))

DDL = """
CREATE TABLE IF NOT EXISTS clima_municipios (
    data_referencia DATE NOT NULL,
    municipio TEXT NOT NULL,
    uf TEXT NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    chuva_acumulada_30d DOUBLE PRECISION,
    chuva_prevista_7d DOUBLE PRECISION,
    temp_open_meteo DOUBLE PRECISION,
    temp_openweather DOUBLE PRECISION,
    diferenca_temp DOUBLE PRECISION,
    suspeito BOOLEAN NOT NULL DEFAULT FALSE,
    falha BOOLEAN NOT NULL DEFAULT FALSE,
    motivo_falha TEXT,
    capturado_em TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (data_referencia, municipio)
);
"""


def _conectar():
    return psycopg.connect(DB_DSN, autocommit=True)


@task(name="carregar_municipios", log_prints=True)
def carregar_municipios() -> list[dict]:
    """Le a carteira e devolve cada municipio uma unica vez (varias apolices podem compartilhar um)."""
    df = pd.read_csv(CARTEIRA_CSV)
    municipios = (
        df[["municipio", "uf", "latitude", "longitude"]]
        .drop_duplicates(subset=["municipio"])
        .to_dict("records")
    )
    print(f"carregar_municipios: {len(municipios)} municipio(s) distinto(s) de {len(df)} apolice(s)")
    return municipios


@task(name="capturar_municipio", retries=3, retry_delay_seconds=10, log_prints=True)
def capturar_municipio(municipio: dict) -> dict:
    """Busca Open-Meteo (chuva + temperatura) e OpenWeatherMap (temperatura) para um municipio."""
    nome = municipio["municipio"]
    lat, lon = municipio["latitude"], municipio["longitude"]

    resp_om = requests.get(
        "https://api.open-meteo.com/v1/forecast",
        params={
            "latitude": lat,
            "longitude": lon,
            "daily": "precipitation_sum",
            "current": "temperature_2m",
            "past_days": 30,
            "forecast_days": 7,
            "timezone": "America/Sao_Paulo",
        },
        timeout=HTTP_TIMEOUT,
    )
    try:
        resp_om.raise_for_status()
    except requests.HTTPError:
        raise RuntimeError(f"Open-Meteo retornou HTTP {resp_om.status_code} para {nome}") from None
    dados_om = resp_om.json()

    hoje = date.today().isoformat()
    datas = dados_om["daily"]["time"]
    chuvas = dados_om["daily"]["precipitation_sum"]
    acumulado_30d = sum(c for d, c in zip(datas, chuvas) if d < hoje and c is not None)
    previsto_7d = sum(c for d, c in zip(datas, chuvas) if d >= hoje and c is not None)
    temp_open_meteo = dados_om["current"]["temperature_2m"]

    api_key = Secret.load("openweathermap-api-key").get()
    resp_owm = requests.get(
        "https://api.openweathermap.org/data/2.5/weather",
        params={"lat": lat, "lon": lon, "units": "metric", "appid": api_key},
        timeout=HTTP_TIMEOUT,
    )
    try:
        resp_owm.raise_for_status()
    except requests.HTTPError:
        # A URL de erro do requests inclui a querystring inteira (com appid=<chave>).
        # Nunca repassar a excecao original nem a URL - so o status code.
        raise RuntimeError(f"OpenWeatherMap retornou HTTP {resp_owm.status_code} para {nome}") from None
    temp_openweather = resp_owm.json()["main"]["temp"]

    diferenca = abs(temp_open_meteo - temp_openweather)
    suspeito = diferenca > LIMIAR_DIVERGENCIA_TEMP
    if suspeito:
        print(f"capturar_municipio: {nome} SUSPEITO - divergencia de temperatura {diferenca:.1f} C")

    return {
        "municipio": nome,
        "uf": municipio["uf"],
        "latitude": lat,
        "longitude": lon,
        "chuva_acumulada_30d": round(acumulado_30d, 1),
        "chuva_prevista_7d": round(previsto_7d, 1),
        "temp_open_meteo": temp_open_meteo,
        "temp_openweather": temp_openweather,
        "diferenca_temp": round(diferenca, 1),
        "suspeito": suspeito,
        "falha": False,
        "motivo_falha": None,
    }


@task(name="persistir_coleta", log_prints=True)
def persistir_coleta(data_referencia: str, resultados: list[dict]) -> int:
    conn = _conectar()
    conn.execute(DDL)
    conn.execute("DELETE FROM clima_municipios WHERE data_referencia = %s", (data_referencia,))
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO clima_municipios
                (data_referencia, municipio, uf, latitude, longitude,
                 chuva_acumulada_30d, chuva_prevista_7d, temp_open_meteo,
                 temp_openweather, diferenca_temp, suspeito, falha, motivo_falha)
            VALUES (%(data_referencia)s, %(municipio)s, %(uf)s, %(latitude)s, %(longitude)s,
                    %(chuva_acumulada_30d)s, %(chuva_prevista_7d)s, %(temp_open_meteo)s,
                    %(temp_openweather)s, %(diferenca_temp)s, %(suspeito)s, %(falha)s, %(motivo_falha)s)
            """,
            [{**r, "data_referencia": data_referencia} for r in resultados],
        )
    conn.close()
    print(f"persistir_coleta: {len(resultados)} municipio(s) gravados para {data_referencia} "
          f"(tabela clima_municipios, acessivel a qualquer worker via Postgres)")
    return len(resultados)


@flow(name="coleta-clima", log_prints=True)
def coleta_clima():
    logger = get_run_logger()
    data_referencia = date.today().isoformat()

    municipios = carregar_municipios()
    futuros = capturar_municipio.map(municipios)

    resultados = []
    falhas = []
    for municipio, futuro in zip(municipios, futuros):
        resultado = futuro.result(raise_on_failure=False)
        if isinstance(resultado, Exception):
            logger.warning(f"Municipio com falha na captura: {municipio['municipio']} - {resultado}")
            falhas.append(municipio["municipio"])
            resultados.append({
                "municipio": municipio["municipio"],
                "uf": municipio["uf"],
                "latitude": municipio["latitude"],
                "longitude": municipio["longitude"],
                "chuva_acumulada_30d": None,
                "chuva_prevista_7d": None,
                "temp_open_meteo": None,
                "temp_openweather": None,
                "diferenca_temp": None,
                "suspeito": False,
                "falha": True,
                "motivo_falha": str(resultado),
            })
        else:
            resultados.append(resultado)

    taxa_falha = len(falhas) / len(municipios) if municipios else 0
    print(f"coleta-clima: {len(municipios)} municipio(s), {len(falhas)} falha(s) "
          f"({taxa_falha:.0%}), municipios com falha: {falhas}")

    persistir_coleta(data_referencia, resultados)

    if taxa_falha > LIMIAR_FALHA_COLETA:
        raise RuntimeError(
            f"{len(falhas)}/{len(municipios)} municipios falharam ({taxa_falha:.0%} > "
            f"{LIMIAR_FALHA_COLETA:.0%}) - problema sistemico (API fora do ar ou chave invalida), "
            f"nao pontual. Coleta marcada como falha; a indenizacao nao sera disparada."
        )

    # Dado pequeno (so a data) trafega para o flow de indenizacao via Prefect Variable.
    Variable.set("calango_agro_data_referencia", data_referencia, overwrite=True)
    print(f"coleta-clima: concluida com sucesso para {data_referencia}")


if __name__ == "__main__":
    coleta_clima()
