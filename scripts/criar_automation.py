"""
scripts/criar_automation.py - cria a Automation que liga os dois pipelines.

Os dois pipelines NAO se chamam diretamente (exigencia do enunciado). Esta
Automation reage ao evento "prefect.flow-run.Completed" de uma run do
deployment coleta-clima/coleta-clima e, so entao, dispara uma run do
deployment indenizacao-diaria/indenizacao-diaria. Se a coleta falhar
(Failed/Crashed), o evento Completed nunca ocorre e a indenizacao nao roda.

Idempotente: se ja existir uma automation com este nome, ela e substituida.

Uso (com os containers no ar e os dois deployments ja registrados via
deploy.py):

    docker compose exec prefect-worker python scripts/criar_automation.py
"""

from datetime import timedelta

from prefect.automations import Automation, EventTrigger, Posture, RunDeployment
from prefect.client.orchestration import get_client

NOME_AUTOMATION = "coleta-concluida-dispara-indenizacao"


async def obter_deployment_id(nome_completo: str) -> str:
    async with get_client() as client:
        deployment = await client.read_deployment_by_name(nome_completo)
        return str(deployment.id)


def main():
    import asyncio

    deployment_coleta_id = asyncio.run(obter_deployment_id("coleta-clima/coleta-clima"))
    deployment_indenizacao_id = asyncio.run(obter_deployment_id("indenizacao-diaria/indenizacao-diaria"))

    try:
        existente = Automation.read(name=NOME_AUTOMATION)
        existente.delete()
        print(f"Automation '{NOME_AUTOMATION}' existente removida, recriando.")
    except ValueError:
        pass

    automation = Automation(
        name=NOME_AUTOMATION,
        description=(
            "Dispara indenizacao-diaria somente quando coleta-clima termina em "
            "Completed. Coleta e indenizacao nao se chamam diretamente."
        ),
        enabled=True,
        trigger=EventTrigger(
            expect={"prefect.flow-run.Completed"},
            match_related={
                "prefect.resource.id": f"prefect.deployment.{deployment_coleta_id}",
                "prefect.resource.role": "deployment",
            },
            posture=Posture.Reactive,
            threshold=1,
            within=timedelta(seconds=0),
        ),
        actions=[
            RunDeployment(
                source="selected",
                deployment_id=deployment_indenizacao_id,
            )
        ],
    ).create()
    print(f"Automation '{NOME_AUTOMATION}' criada (id={automation.id}).")
    print(f"  Gatilho: Completed de coleta-clima/coleta-clima (deployment {deployment_coleta_id})")
    print(f"  Acao: roda indenizacao-diaria/indenizacao-diaria (deployment {deployment_indenizacao_id})")


if __name__ == "__main__":
    main()
