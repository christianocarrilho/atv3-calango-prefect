"""Cria o Secret Block com a conexão do banco calango (executado pelo prefect-init)."""
import os

from prefect.blocks.system import Secret

senha = os.environ["CALANGO_DB_PASSWORD"]
Secret(value=f"postgresql://calango:{senha}@postgres:5432/calango").save(
    "calango-db", overwrite=True
)
print("Secret Block calango-db salvo")
