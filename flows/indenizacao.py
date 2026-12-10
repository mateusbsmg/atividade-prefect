"""
flows/indenizacao.py - pipeline de indenizacao da Calango Agro.

Nao tem agendamento proprio: so roda disparado pela Automation quando a
coleta-clima termina com sucesso (ver scripts/criar_automation.py). Le a
data_referencia de uma Prefect Variable (o unico dado pequeno trafegado
entre os dois pipelines) e os dados climaticos dessa data no Postgres
(gravados pela coleta - tabela compartilhada entre workers).

Para cada apolice da carteira:
  - municipio suspeito ou com falha -> conferencia manual (nao gera
    indenizacao nem alerta);
  - chuva acumulada < limite contratado -> indenizacao = valor_segurado * fator;
  - limite <= acumulado <= 1.2*limite e previsao < 5mm nos 7 dias -> alerta;
  - caso contrario -> ok (nenhuma acao).
"""

import os
from datetime import date

import pandas as pd
import psycopg
from prefect import flow, task
from prefect.variables import Variable

CARTEIRA_CSV = os.environ.get("CARTEIRA_CSV", "/opt/prefect/carteira.csv")
DB_DSN = os.environ.get("CALANGO_DB_DSN", "postgresql://calango:calango@postgres:5432/calango_agro")
FAIXA_ALERTA = 1.2
CHUVA_PREVISTA_ALERTA_MM = 5.0

DDL = """
CREATE TABLE IF NOT EXISTS decisoes_apolices (
    data_referencia DATE NOT NULL,
    apolice TEXT NOT NULL,
    municipio TEXT NOT NULL,
    cultura TEXT,
    decisao TEXT NOT NULL,
    valor_indenizacao NUMERIC,
    detalhe TEXT,
    decidido_em TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (data_referencia, apolice)
);
"""


def _conectar():
    return psycopg.connect(DB_DSN, autocommit=True)


@task(name="carregar_clima_do_dia", log_prints=True)
def carregar_clima_do_dia(data_referencia: str) -> dict:
    conn = _conectar()
    with conn.cursor() as cur:
        cur.execute(
            "SELECT municipio, chuva_acumulada_30d, chuva_prevista_7d, suspeito, falha "
            "FROM clima_municipios WHERE data_referencia = %s",
            (data_referencia,),
        )
        colunas = [c.name for c in cur.description]
        linhas = {row[0]: dict(zip(colunas, row)) for row in cur.fetchall()}
    conn.close()
    print(f"carregar_clima_do_dia: {len(linhas)} municipio(s) encontrados para {data_referencia}")
    return linhas


@task(name="decidir_apolices", log_prints=True)
def decidir_apolices(data_referencia: str, clima_por_municipio: dict) -> list[dict]:
    carteira = pd.read_csv(CARTEIRA_CSV)
    decisoes = []
    for _, apolice in carteira.iterrows():
        clima = clima_por_municipio.get(apolice["municipio"])
        if clima is None or clima["falha"]:
            decisoes.append(_decisao(data_referencia, apolice, "conferencia_manual",
                                      detalhe="municipio sem dado climatico (falha na coleta)"))
            continue
        if clima["suspeito"]:
            decisoes.append(_decisao(data_referencia, apolice, "conferencia_manual",
                                      detalhe="municipio suspeito (estacoes divergindo)"))
            continue

        acumulado = clima["chuva_acumulada_30d"]
        previsto = clima["chuva_prevista_7d"]
        limite = apolice["limite_chuva_mm"]

        if acumulado < limite:
            valor = round(apolice["valor_segurado"] * apolice["fator"], 2)
            decisoes.append(_decisao(data_referencia, apolice, "indenizacao", valor=valor,
                                      detalhe=f"acumulado {acumulado}mm < limite {limite}mm"))
        elif limite <= acumulado <= FAIXA_ALERTA * limite and previsto < CHUVA_PREVISTA_ALERTA_MM:
            decisoes.append(_decisao(data_referencia, apolice, "alerta",
                                      detalhe=f"acumulado {acumulado}mm proximo do limite {limite}mm "
                                              f"e previsao de so {previsto}mm nos proximos 7 dias"))
        else:
            decisoes.append(_decisao(data_referencia, apolice, "ok",
                                      detalhe=f"acumulado {acumulado}mm, limite {limite}mm"))

    qtd_indenizacao = sum(1 for d in decisoes if d["decisao"] == "indenizacao")
    qtd_alerta = sum(1 for d in decisoes if d["decisao"] == "alerta")
    qtd_conferencia = sum(1 for d in decisoes if d["decisao"] == "conferencia_manual")
    total_indenizado = sum(d["valor_indenizacao"] or 0 for d in decisoes)
    print(f"decidir_apolices: {qtd_indenizacao} indenizacao(oes) (R$ {total_indenizado:,.2f}), "
          f"{qtd_alerta} alerta(s), {qtd_conferencia} em conferencia manual, "
          f"de {len(decisoes)} apolice(s) no total")
    return decisoes


def _decisao(data_referencia, apolice, decisao, valor=None, detalhe=""):
    return {
        "data_referencia": data_referencia,
        "apolice": apolice["apolice"],
        "municipio": apolice["municipio"],
        "cultura": apolice["cultura"],
        "decisao": decisao,
        "valor_indenizacao": valor,
        "detalhe": detalhe,
    }


@task(name="persistir_decisoes", log_prints=True)
def persistir_decisoes(decisoes: list[dict]) -> int:
    conn = _conectar()
    conn.execute(DDL)
    data_referencia = decisoes[0]["data_referencia"]
    conn.execute("DELETE FROM decisoes_apolices WHERE data_referencia = %s", (data_referencia,))
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO decisoes_apolices
                (data_referencia, apolice, municipio, cultura, decisao, valor_indenizacao, detalhe)
            VALUES (%(data_referencia)s, %(apolice)s, %(municipio)s, %(cultura)s,
                    %(decisao)s, %(valor_indenizacao)s, %(detalhe)s)
            """,
            decisoes,
        )
    conn.close()
    print(f"persistir_decisoes: {len(decisoes)} decisao(oes) gravadas para {data_referencia} "
          f"(tabela decisoes_apolices, auditavel por data)")
    return len(decisoes)


@flow(name="indenizacao-diaria", log_prints=True)
def indenizacao_diaria():
    data_referencia = Variable.get("calango_agro_data_referencia", default=date.today().isoformat())
    print(f"indenizacao-diaria: processando data_referencia={data_referencia}")

    clima_por_municipio = carregar_clima_do_dia(data_referencia)
    decisoes = decidir_apolices(data_referencia, clima_por_municipio)
    persistir_decisoes(decisoes)
    print("indenizacao-diaria: concluida")


if __name__ == "__main__":
    indenizacao_diaria()
