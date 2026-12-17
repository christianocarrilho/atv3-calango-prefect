"""Gera a carteira de simulação com limites calibrados para o clima do dia.

Roda dentro de um worker (que já tem requests) e escreve o CSV na saída padrão:

    docker compose -f prefect-workers/docker-compose.worker.yml exec -T prefect-worker \
        python - < prefect-workers/simulacao/calibrar.py > carteira-nova.csv \
        && mv carteira-nova.csv prefect-workers/simulacao/carteira-simulacao.csv

Rode com os workers na carteira oficial (sem o override de simulação): o script lê
/opt/prefect/carteira.csv, que o override substituiria.

Saída = 40 apólices oficiais + até 3 apólices TST de alerta + 1 apólice de falha (TST-0004, coordenada inválida).
Para o alerta, escolhe municípios fora da carteira com previsão de 7 dias abaixo
de 5 mm e define limite = acumulado / 1,1, que fica no meio da faixa
limite <= acumulado <= 1,2 x limite. São até três porque um município marcado
como suspeito vai para conferência manual, não para alerta.
"""

import csv
import io
import math
import sys

import requests

# Municípios do norte de Minas, fora da carteira, em geral mais secos.
CANDIDATOS = [
    ("Espinosa", -14.926, -42.819),
    ("Montalvânia", -14.42, -44.37),
    ("Monte Azul", -15.155, -42.875),
    ("Manga", -14.756, -43.931),
    ("Porteirinha", -15.744, -43.028),
    ("Salinas", -16.170, -42.291),
    ("Jaíba", -15.338, -43.674),
]


def chuva(lat, lon):
    resposta = requests.get(
        "https://api.open-meteo.com/v1/forecast",
        params={"latitude": lat, "longitude": lon, "past_days": 30, "forecast_days": 7,
                "daily": "precipitation_sum", "timezone": "America/Sao_Paulo"},
        timeout=15,
    )
    resposta.raise_for_status()
    dias = resposta.json()["daily"]["precipitation_sum"]
    return round(sum(dias[:30]), 1), round(sum(dias[30:]), 1)


with open("/opt/prefect/carteira.csv", encoding="utf-8-sig") as arquivo:
    oficiais = [linha for linha in csv.DictReader(arquivo) if linha["apolice"].startswith("AGR-")]
if not oficiais:
    sys.exit("Carteira oficial não encontrada: rode sem o override de simulação.")

testes = []
for municipio, lat, lon in CANDIDATOS:
    acumulado, previsao = chuva(lat, lon)
    limite = math.floor(acumulado / 1.1)
    if previsao < 5 and limite >= 20 and limite <= acumulado <= 1.2 * limite:
        testes.append((municipio, lat, lon, limite))
        print(f"alerta esperado: {municipio} acumulado {acumulado} mm, previsão {previsao} mm, "
              f"limite {limite}", file=sys.stderr)
    if len(testes) == 3:
        break
if not testes:
    sys.exit("Nenhum candidato com previsão abaixo de 5 mm hoje: o alerta não pode ser simulado.")

saida = io.StringIO()
escritor = csv.DictWriter(saida, fieldnames=list(oficiais[0]), lineterminator="\n")
escritor.writeheader()
escritor.writerows(oficiais)
for i, (municipio, lat, lon, limite) in enumerate(testes, start=1):
    escritor.writerow({"apolice": f"TST-{i:04d}", "municipio": municipio, "uf": "MG",
                       "latitude": lat, "longitude": lon, "cultura": "milho",
                       "limite_chuva_mm": limite, "valor_segurado": 50000, "fator": 0.35})
escritor.writerow({"apolice": "TST-0004", "municipio": "Coordenada Inválida", "uf": "MG",
                   "latitude": 999, "longitude": 999, "cultura": "milho",
                   "limite_chuva_mm": 150, "valor_segurado": 50000, "fator": 0.35})
sys.stdout.write(saida.getvalue())
