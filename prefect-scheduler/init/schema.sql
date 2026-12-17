-- Executado como calango no banco calango (idempotente).
-- Resultado de cada dia, identificado pela data de referência, para auditoria.

CREATE TABLE IF NOT EXISTS coletas (
    coleta_id        uuid PRIMARY KEY,          -- flow_run.id da coleta
    data_referencia  date NOT NULL,             -- dia em America/Sao_Paulo
    municipios       integer NOT NULL,
    falhas           integer NOT NULL,
    concluida        boolean NOT NULL,          -- falhas <= 20%
    gravado_em       timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS coleta_municipios (
    coleta_id  uuid REFERENCES coletas,
    municipio  text,
    situacao   text NOT NULL,                   -- normal | suspeito | falha
    dados      jsonb NOT NULL,                  -- medições ou motivo da falha
    PRIMARY KEY (coleta_id, municipio)
);

CREATE TABLE IF NOT EXISTS decisoes (
    coleta_id       uuid REFERENCES coletas,
    apolice         text,
    municipio       text NOT NULL,
    decisao         text NOT NULL,              -- indenização | alerta | conferência manual | sem acionamento
    indenizacao_rs  numeric(14, 2) NOT NULL,
    apolice_dados   jsonb NOT NULL,             -- linha da carteira usada na decisão
    decidido_em     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (coleta_id, apolice)
);

-- Uma linha por apólice: a decisão e os dados climáticos que a sustentaram.
CREATE OR REPLACE VIEW auditoria AS
SELECT c.data_referencia,
       d.coleta_id,
       d.apolice,
       d.municipio,
       (d.apolice_dados ->> 'limite_chuva_mm')::numeric AS limite_mm,
       (m.dados ->> 'acumulado_mm')::numeric            AS acumulado_mm,
       (m.dados ->> 'previsao_mm')::numeric             AS previsao_mm,
       m.situacao,
       d.decisao,
       d.indenizacao_rs
FROM decisoes d
JOIN coletas c USING (coleta_id)
JOIN coleta_municipios m ON m.coleta_id = d.coleta_id AND m.municipio = d.municipio;
