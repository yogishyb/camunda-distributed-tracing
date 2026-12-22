-- POSTGRES_DB creates profiles first. Flyway connects to flow_gateway to create its tables.
SELECT 'CREATE DATABASE flow_gateway OWNER profiles'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'flow_gateway')
\gexec
