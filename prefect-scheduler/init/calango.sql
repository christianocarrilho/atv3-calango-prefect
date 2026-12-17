-- Executado como administrador do Postgres (idempotente).
-- Cria o usuário e o banco da aplicação, separados das tabelas do Prefect.
SELECT 'CREATE ROLE calango LOGIN'
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'calango')\gexec

-- A senha vem do .env (CALANGO_DB_PASSWORD) e é reaplicada a cada subida.
ALTER ROLE calango PASSWORD :'senha';

SELECT 'CREATE DATABASE calango OWNER calango'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'calango')\gexec
