"""Acesso ao banco calango, onde fica o resultado de cada dia para auditoria.

O banco está no Postgres do scheduler e é acessível por qualquer worker da
rede. A URL de conexão, com a senha, fica no Secret Block calango-db.
"""

import psycopg
from prefect.blocks.system import Secret
from psycopg.types.json import Jsonb


def conectar():
    return psycopg.connect(Secret.load("calango-db").get())


def gravar_coleta(coleta_id, data, resultados, falhas, concluida):
    # O Retry de uma run pela UI reaproveita o flow_run.id: a nova tentativa
    # substitui o registro anterior em vez de violar a chave primária.
    with conectar() as con:
        con.execute(
            "INSERT INTO coletas (coleta_id, data_referencia, municipios, falhas, concluida)"
            " VALUES (%s, %s, %s, %s, %s)"
            " ON CONFLICT (coleta_id) DO UPDATE SET"
            " data_referencia = EXCLUDED.data_referencia, municipios = EXCLUDED.municipios,"
            " falhas = EXCLUDED.falhas, concluida = EXCLUDED.concluida, gravado_em = now()",
            (coleta_id, data, len(resultados), falhas, concluida),
        )
        con.cursor().executemany(
            "INSERT INTO coleta_municipios (coleta_id, municipio, situacao, dados)"
            " VALUES (%s, %s, %s, %s)"
            " ON CONFLICT (coleta_id, municipio) DO UPDATE SET"
            " situacao = EXCLUDED.situacao, dados = EXCLUDED.dados",
            [(coleta_id, nome, r["situacao"], Jsonb(r)) for nome, r in resultados.items()],
        )


def ler_coleta(coleta_id):
    with conectar() as con:
        linhas = con.execute(
            "SELECT municipio, dados FROM coleta_municipios WHERE coleta_id = %s",
            (coleta_id,),
        ).fetchall()
    if not linhas:
        raise ValueError(f"Coleta {coleta_id} não encontrada no banco")
    return dict(linhas)


def gravar_decisoes(coleta_id, decisoes):
    # Reexecutar a indenização da mesma coleta substitui as decisões anteriores.
    with conectar() as con:
        con.cursor().executemany(
            "INSERT INTO decisoes"
            " (coleta_id, apolice, municipio, decisao, indenizacao_rs, apolice_dados)"
            " VALUES (%s, %s, %s, %s, %s, %s)"
            " ON CONFLICT (coleta_id, apolice) DO UPDATE SET"
            " decisao = EXCLUDED.decisao, indenizacao_rs = EXCLUDED.indenizacao_rs,"
            " apolice_dados = EXCLUDED.apolice_dados, decidido_em = now()",
            [
                (coleta_id, d["apolice"], d["municipio"], d["decisao"],
                 d["indenizacao_rs"], Jsonb(d["dados_apolice"]))
                for d in decisoes
            ],
        )
