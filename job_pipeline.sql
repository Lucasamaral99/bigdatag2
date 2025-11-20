-- Pipeline: DataGen → Kafka
-- Tópico: topic_1117265

-- Adicionar connectors ao classpath
ADD JAR 'file:///opt/flink/connectors/flink-connector-faker-0.5.3.jar';
ADD JAR 'file:///opt/flink/connectors/flink-sql-connector-kafka-3.1.0-1.17.jar';

-- 1. Tabela source com DataGen
CREATE TEMPORARY TABLE faker_source (
    id INT,
    nome STRING,
    data_criacao TIMESTAMP(3),
    valor DOUBLE
) WITH (
    'connector' = 'faker',
    'fields.id.expression' = '#{number.numberBetween ''1'',''5000''}',
    'fields.nome.expression' = '#{Lorem.characters ''10''}',
    'fields.data_criacao.expression' = '#{date.past ''5'',''SECONDS''}',
    'fields.valor.expression' = '#{number.randomDouble ''2'',''10'',''1000''}',
    'rows-per-second' = '10'
);

-- 2. Tabela sink para Kafka
CREATE TEMPORARY TABLE kafka_sink (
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
    'properties.auto.offset.reset' = 'earliest'
);

-- Inserir dados no Kafka (Faker → Kafka)
INSERT INTO kafka_sink 
SELECT id, nome, data_criacao, valor, CURRENT_TIMESTAMP 
FROM faker_source;