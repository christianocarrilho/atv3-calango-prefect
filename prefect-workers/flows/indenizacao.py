import csv
from decimal import Decimal
from pathlib import Path
from uuid import UUID

from banco import gravar_decisoes, ler_coleta
from prefect import flow, task

BASE = Path(__file__).resolve().parents[1]


@task
def decidir(apolice, clima):
    limite = Decimal(apolice["limite_chuva_mm"])
    if clima["situacao"] in ("falha", "suspeito"):
        return "conferência manual", 0
    acumulado = Decimal(str(clima["acumulado_mm"]))
    if acumulado < limite:
        valor = Decimal(apolice["valor_segurado"]) * Decimal(apolice["fator"])
        return "indenização", float(round(valor, 2))
    if acumulado <= Decimal("1.2") * limite and clima["previsao_mm"] < 5:
        return "alerta", 0
    return "sem acionamento", 0


@flow(log_prints=True)
def indenizacao(coleta_id: UUID):
    dados = ler_coleta(coleta_id)
    decisoes = []
    with (BASE / "carteira.csv").open(encoding="utf-8-sig") as arquivo:
        for apolice in csv.DictReader(arquivo):
            clima = dados[apolice["municipio"]]
            decisao, valor = decidir(apolice, clima)
            decisoes.append({
                "apolice": apolice["apolice"],
                "municipio": apolice["municipio"],
                "decisao": decisao,
                "indenizacao_rs": valor,
                "dados_apolice": apolice,
            })

    gravar_decisoes(coleta_id, decisoes)
    for tipo in ("indenização", "alerta", "conferência manual", "sem acionamento"):
        itens = [p for p in decisoes if p["decisao"] == tipo]
        print(f"{tipo}: {len(itens)}")
        for p in itens:
            print(f"{p['apolice']} - {p['municipio']} - R$ {p['indenizacao_rs']:.2f}")
    print(f"Decisões gravadas no banco calango: coleta_id={coleta_id}")
