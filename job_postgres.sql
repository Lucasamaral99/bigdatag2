-- Job separado: Kafka → PostgreSQL
-- Tópico: topic_1117265

-- Adicionar connectors ao classpath (INCLUINDO DRIVER POSTGRES)
ADD JAR 'file:///opt/flink/connectors/flink-connector-jdbc-3.1.2-1.17.jar';
ADD JAR 'file:///opt/flink/connectors/flink-sql-connector-kafka-3.1.0-1.17.jar';
ADD JAR 'file:///opt/flink/connectors/postgresql-42.6.0.jar';

-- Tabela source para ler do Kafka
CREATE TEMPORARY TABLE kafka_source (
    id INT,
    nome STRING,
    data_criacao TIMESTAMP(3),
    valor DOUBLE,
    process_ts TIMESTAMP(3)
) WITH (
    'connector' = 'kafka',
    'topic' = 'topic_1117265',
    'properties.bootstrap.servers' = 'kafka:29092',
    'value.format' = 'json',
    'scan.startup.mode' = 'earliest-offset',
    'properties.auto.offset.reset' = 'earliest',
    'properties.group.id' = 'flink-postgres-consumer'
);

-- Tabela sink para PostgreSQL
CREATE TEMPORARY TABLE postgres_sink (
    id INT,
    nome STRING,
    data_criacao TIMESTAMP(3),
    valor DOUBLE,
    process_ts TIMESTAMP(3)
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/bigdata',
    'table-name' = 'dados_pipeline_bigdata',
    'username' = 'postgres',
    'password' = 'postgres',
    'driver' = 'org.postgresql.Driver'
);

-- Inserir dados no PostgreSQL (Kafka → PostgreSQL)
INSERT INTO postgres_sink 
SELECT id, nome, data_criacao, valor, process_ts 
FROM kafka_source;