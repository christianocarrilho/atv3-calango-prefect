"""Testes das regras de decisão por apólice (tarefas 6, 7 e 8 do enunciado).

decidir.fn é a função original por trás do @task: os testes não precisam de
servidor do Prefect, banco nem rede.
"""

import pytest
from indenizacao import decidir

regra = decidir.fn


def apolice(limite="150", valor="100000", fator="0.4"):
    # Como no carteira.csv, os campos chegam como texto.
    return {"limite_chuva_mm": limite, "valor_segurado": valor, "fator": fator}


def clima(acumulado, previsao=20.0, situacao="normal"):
    # Como no coleta_municipios: números vindos do JSON.
    return {"acumulado_mm": acumulado, "previsao_mm": previsao, "situacao": situacao}


# ── Tarefa 8: municípios suspeitos ou com falha ─────────────────────────────


def test_municipio_com_falha_vai_para_conferencia_manual():
    # Na falha não há medições: a regra não pode depender delas.
    assert regra(apolice(), {"situacao": "falha", "erro": "HTTP 401"}) == ("conferência manual", 0)


@pytest.mark.parametrize("acumulado, previsao", [
    (50.0, 20.0),   # pela chuva, seria indenização
    (160.0, 1.0),   # pela chuva, seria alerta
    (300.0, 20.0),  # pela chuva, seria sem acionamento
])
def test_suspeito_vai_para_conferencia_manual_sem_indenizar_nem_alertar(acumulado, previsao):
    assert regra(apolice(), clima(acumulado, previsao, "suspeito")) == ("conferência manual", 0)


# ── Tarefa 6: indenização quando acumulado < limite ─────────────────────────


def test_acumulado_abaixo_do_limite_indeniza_valor_segurado_vezes_fator():
    assert regra(apolice("150", "100000", "0.4"), clima(149.9)) == ("indenização", 40000.0)


def test_acumulado_igual_ao_limite_nao_indeniza():
    # A regra é estrita: acumulado < limite.
    decisao, valor = regra(apolice("150"), clima(150.0, previsao=20.0))
    assert decisao != "indenização"
    assert valor == 0


def test_indenizacao_usa_aritmetica_decimal():
    # Apólice real AGR-0005: em float, 85000 * 0.35 = 29749.999999999996.
    assert regra(apolice("180", "85000", "0.35"), clima(159.6)) == ("indenização", 29750.0)


def test_estacao_com_zero_mm_e_temperaturas_coerentes_indeniza():
    # decidir não filtra o 0 mm: a proteção contra a estação com defeito é a
    # comparação de temperaturas na coleta, que marca o município como suspeito.
    assert regra(apolice(), clima(0.0))[0] == "indenização"
    assert regra(apolice(), clima(0.0, situacao="suspeito"))[0] == "conferência manual"


# ── Tarefa 7: alerta quando limite <= acumulado <= 1,2 x limite e previsão < 5 mm


@pytest.mark.parametrize("acumulado", [
    150.0,  # borda inferior: igual ao limite
    165.0,  # meio da faixa
    180.0,  # borda superior: igual a 1,2 x limite
])
def test_alerta_dentro_da_faixa_com_previsao_seca(acumulado):
    assert regra(apolice("150"), clima(acumulado, previsao=4.9)) == ("alerta", 0)


def test_acima_de_1_2_vezes_o_limite_nao_alerta():
    assert regra(apolice("150"), clima(180.1, previsao=0.0)) == ("sem acionamento", 0)


@pytest.mark.parametrize("previsao, esperado", [
    (4.99, "alerta"),
    (5.0, "sem acionamento"),  # a regra é estrita: previsão < 5 mm
    (30.0, "sem acionamento"),
])
def test_alerta_exige_previsao_abaixo_de_5_mm(previsao, esperado):
    assert regra(apolice("150"), clima(165.0, previsao))[0] == esperado


def test_borda_superior_do_alerta_usa_aritmetica_decimal():
    # Em float, 1.2 * 149 = 178.79999999999998 e 178,8 mm ficaria fora da faixa.
    assert regra(apolice("149"), clima(178.8, previsao=1.0)) == ("alerta", 0)


# ── Demais casos ────────────────────────────────────────────────────────────


def test_chuva_acima_da_faixa_fica_sem_acionamento():
    assert regra(apolice("150"), clima(250.0, previsao=40.0)) == ("sem acionamento", 0)


@pytest.mark.parametrize("acumulado, previsao, situacao, esperado", [
    (100.0, 20.0, "normal", "indenização"),
    (160.0, 2.0, "normal", "alerta"),
    (160.0, 20.0, "normal", "sem acionamento"),
    (100.0, 2.0, "suspeito", "conferência manual"),
])
def test_cada_apolice_recebe_exatamente_uma_decisao(acumulado, previsao, situacao, esperado):
    decisao, valor = regra(apolice("150"), clima(acumulado, previsao, situacao))
    assert decisao == esperado
    assert (valor > 0) == (decisao == "indenização")
