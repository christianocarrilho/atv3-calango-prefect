from pathlib import Path

from prefect import flow
from prefect.events import DeploymentEventTrigger
from prefect.schedules import Cron

if __name__ == "__main__":
    origem = str(Path(__file__).parent)
    coleta_id = flow.from_source(
        source=origem,
        entrypoint="flows/coleta.py:coleta",
    ).deploy(
        name="coleta-diaria",
        work_pool_name="calango",
        schedules=[Cron("0 6 * * *", timezone="America/Sao_Paulo")],
    )

    flow.from_source(
        source=origem,
        entrypoint="flows/indenizacao.py:indenizacao",
    ).deploy(
        name="indenizacao-automatica",
        work_pool_name="calango",
        triggers=[
            DeploymentEventTrigger(
                name="Indenizar após coleta concluída",
                expect={"prefect.flow-run.Completed"},
                match_related={
                    "prefect.resource.id": f"prefect.deployment.{coleta_id}"
                },
                parameters={"coleta_id": "{{ flow_run.id | string }}"},
            )
        ],
    )
