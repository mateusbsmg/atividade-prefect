-- Roda uma unica vez, na primeira inicializacao do volume do Postgres
-- (docker-entrypoint-initdb.d). Cria o banco de negocio "calango_agro",
-- separado do banco de metadados do Prefect (POSTGRES_DB), para o
-- resultado do dia (clima + decisoes de apolice) ficar guardado num lugar
-- acessivel a qualquer worker, independente do backend do Prefect.
CREATE DATABASE calango_agro;
