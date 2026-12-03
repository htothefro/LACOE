-- Control tables for the ingestion framework. Run once per environment catalog by an
-- admin (replace ${env} with dev / test / prod). Grant the pipeline service principal
-- USE SCHEMA, SELECT and MODIFY on ops; nobody else needs write access.

create schema if not exists ${env}.ops;

create table if not exists ${env}.ops.ingest_watermarks (
    feed        string    not null,
    watermark   string    not null,
    batch_id    string,
    updated_at  timestamp
);

create table if not exists ${env}.ops.ingest_runs (
    run_id          string,
    feed            string,
    batch_id        string,
    started_at      timestamp,
    finished_at     timestamp,
    status          string,   -- success | warn | failed
    rows_extracted  bigint,
    rows_loaded     bigint,
    files_written   bigint,
    rescued_rows    bigint,
    message         string
);

-- Landing + Bronze schemas/volumes (one volume per source system):
--   create schema if not exists ${env}.landing;
--   create volume if not exists ${env}.landing.sis;
--   create volume if not exists ${env}.landing._checkpoints;
--   create schema if not exists ${env}.bronze_sis;
