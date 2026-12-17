import csv
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from banco import gravar_coleta
from prefect import flow, task
from prefect.blocks.system import Secret
from prefect.runtime import flow_run

BASE = Path(__file__).resolve().parents[1]
FUSO = "America/Sao_Paulo"


@task(retries=2, retry_delay_seconds=10, task_run_name="Clima - {municipio}")
def buscar_clima(municipio, latitude, longitude, data):
    coords = {"latitude": latitude, "longitude": longitude}
    resposta = requests.get(
        "https://api.open-meteo.com/v1/forecast",
        params={
            **coords,
            "past_days": 30,
            "forecast_days": 7,
            "daily": "precipitation_sum",
            "current": "temperature_2m",
            "timezone": FUSO,
        },
        timeout=15,
    )
    resposta.raise_for_status()
    clima = resposta.json()
    diaria = clima["daily"]
    chuva = diaria["precipitation_sum"]
    dias = [(data + timedelta(days=i)).isoformat() for i in range(-30, 7)]
    if diaria["time"] != dias or len(chuva) != 37 or None in chuva:
        raise ValueError("Período de chuva incompleto")
    meteo = clima["current"]["temperature_2m"]

    chave = Secret.load("openweathermap").get()
    try:
        resposta = requests.get(
            "https://api.openweathermap.org/data/2.5/weather",
            params={
                "lat": latitude,
                "lon": longitude,
                "units": "metric",
                "appid": chave,
            },
            timeout=15,
        )
    except requests.RequestException:
        raise RuntimeError("Falha de conexão com OpenWeatherMap") from None
    # raise_for_status incluiria a URL com a chave na mensagem.
    if resposta.status_code != 200:
        raise RuntimeError(f"OpenWeatherMap HTTP {resposta.status_code}")
    temperatura = resposta.json()["main"]["temp"]
    diferenca = abs(Decimal(str(meteo)) - Decimal(str(temperatura)))
    return {
        **coords,
        "temperatura_meteo_c": meteo,
        "temperatura_owm_c": temperatura,
        "acumulado_mm": round(sum(chuva[:30]), 2),
        "previsao_mm": round(sum(chuva[30:]), 2),
        "situacao": "suspeito" if diferenca > 3 else "normal",
        # Série dia a dia que originou os totais: prova em caso de contestação.
        "chuva_diaria_mm": dict(zip(diaria["time"], chuva)),
    }


@flow(log_prints=True)
def coleta():
    data = datetime.now(ZoneInfo(FUSO)).date()
    with (BASE / "carteira.csv").open(encoding="utf-8-sig") as arquivo:
        cidades = {p["municipio"]: p for p in csv.DictReader(arquivo)}

    tarefas = {
        nome: buscar_clima.submit(nome, p["latitude"], p["longitude"], data)
        for nome, p in cidades.items()
    }
    resultados = {}
    falhas = 0
    for nome, tarefa in tarefas.items():
        tarefa.wait()
        if tarefa.state.is_completed():
            resultados[nome] = tarefa.result()
        else:
            resultados[nome] = {"situacao": "falha", "erro": tarefa.state.message}
            falhas += 1

    for status in ("suspeito", "falha"):
        nomes = [n for n, r in resultados.items() if r["situacao"] == status]
        print(f"Municípios ({status}): {nomes}")

    # Grava antes de decidir o estado: coletas com falha também ficam registradas.
    concluida = falhas <= len(cidades) * 0.20
    gravar_coleta(flow_run.id, data, resultados, falhas, concluida)
    print(
        f"{falhas} falhas em {len(cidades)} municípios. "
        f"Gravado no banco calango: coleta_id={flow_run.id}, data={data}"
    )
    if not concluida:
        raise RuntimeError("Mais de 20% dos municípios falharam")
