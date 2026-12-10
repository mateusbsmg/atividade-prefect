"""
deploy.py - registra os dois deployments no work pool "calango-agro".

Roda DENTRO da imagem do worker (mesmo padrao do laboratorio Encontro 05,
parte2-distribuido/prefect-workers/deploy.py), para o caminho do codigo
registrado (/opt/prefect) ser o mesmo que o worker enxerga ao executar:

    docker compose run --rm prefect-worker python deploy.py

- coleta-clima: agendada todo dia as 06:00, timezone America/Sao_Paulo.
- indenizacao-diaria: sem agendamento proprio - so e disparada pela
  Automation (scripts/criar_automation.py), reagindo ao Completed da coleta.
"""

from pathlib import Path

from prefect import flow
from prefect.client.schemas.schedules import CronSchedule

WORK_POOL = "calango-agro"
BASE = str(Path(__file__).parent)

if __name__ == "__main__":
    flow.from_source(
        source=BASE,
        entrypoint="flows/coleta.py:coleta_clima",
    ).deploy(
        name="coleta-clima",
        work_pool_name=WORK_POOL,
        schedule=CronSchedule(cron="0 6 * * *", timezone="America/Sao_Paulo"),
        tags=["calango-agro", "coleta"],
    )
    print("Deployment 'coleta-clima/coleta-clima' registrado (todo dia 06:00 America/Sao_Paulo).")

    flow.from_source(
        source=BASE,
        entrypoint="flows/indenizacao.py:indenizacao_diaria",
    ).deploy(
        name="indenizacao-diaria",
        work_pool_name=WORK_POOL,
        tags=["calango-agro", "indenizacao"],
        # Sem schedule: so roda via Automation (ou disparo manual).
    )
    print("Deployment 'indenizacao-diaria/indenizacao-diaria' registrado (sem agendamento proprio).")
    print("Veja na UI: http://localhost:4200/deployments")
