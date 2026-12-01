{% macro clickhouse_bootstrap() %}
    {% if execute %}
        {% for db in ['kafka', 'bronze', 'silver', 'gold'] %}
            {% do run_query("CREATE DATABASE IF NOT EXISTS " ~ db) %}
        {% endfor %}

        {% set nc_name = var('kafka_named_collection', 'redpanda_kafka') %}
        {% set nc_body %}
            kafka_broker_list = '{{ var("redpanda_broker", "redpanda:9092") }}',
            kafka_format = '{{ var("kafka_format", "JSONEachRow") }}',
            kafka_num_consumers = {{ var('kafka_num_consumers', 1) }},
            kafka_max_block_size = {{ var('kafka_max_block_size', 1048576) }},
            kafka_handle_error_mode = '{{ var("kafka_handle_error_mode", "stream") }}',
            `kafka.security_protocol` = '{{ var("kafka_security_protocol", "sasl_plaintext") }}',
            `kafka.sasl_mechanism` = '{{ var("kafka_sasl_mechanism", "SCRAM-SHA-256") }}',
            `kafka.sasl_username` = '{{ var("kafka_sasl_username") }}',
            `kafka.sasl_password` = '{{ var("kafka_sasl_password") }}',
            `kafka.auto_offset_reset` = '{{ var("kafka_auto_offset_reset", "earliest") }}'
        {% endset %}

        {# Mantem a Named Collection (incluindo autenticacao SASL do librdkafka) gerenciada 100% pelo dbt #}
        {% set nc_exists = run_query(
            "SELECT count() FROM system.named_collections WHERE name = '" ~ nc_name ~ "'"
        ).columns[0].values()[0] | int %}

        {% if nc_exists == 0 %}
            {% do run_query("CREATE NAMED COLLECTION IF NOT EXISTS " ~ nc_name ~ " AS " ~ nc_body) %}
            {{ log("Named Collection '" ~ nc_name ~ "' (com SASL SCRAM-SHA-256) criada no ClickHouse via dbt.", info=True) }}
        {% else %}
            {% do run_query("ALTER NAMED COLLECTION " ~ nc_name ~ " SET " ~ nc_body) %}
        {% endif %}

        {# Garante a criacao das tabelas ENGINE = Kafka declaradas em _kafka__sources.yml #}
        {% do sync_kafka_source_tables(recreate=var('recreate_kafka_tables', false)) %}
    {% endif %}
{% endmacro %}


{% macro sync_kafka_source_tables(recreate=false) %}
    {% if execute %}
        {% set nc_name = var('kafka_named_collection', 'redpanda_kafka') %}
        {% set topic_prefix = var('debezium_topic_prefix', 'cdc') %}

        {% for src in graph.sources.values() | selectattr('source_name', 'equalto', 'kafka') %}
            {% set meta = src.config.meta if (src.config is defined and src.config.meta) else src.meta %}
            {% set schema_name = src.schema %}
            {% set table_name = src.identifier or src.name %}
            {% set topic = topic_prefix ~ '.' ~ meta['kafka_topic'] %}
            {% set group_name = meta['kafka_group_name'] %}

            {% if recreate %}
                {{ log("Recriando tabela Kafka `" ~ schema_name ~ "`.`" ~ table_name ~ "`...", info=True) }}
                {% do run_query("DROP TABLE IF EXISTS `" ~ schema_name ~ "`.`" ~ table_name ~ "` SYNC") %}
            {% endif %}

            {% set create_sql %}
                CREATE TABLE IF NOT EXISTS `{{ schema_name }}`.`{{ table_name }}`
                (
                    {%- for col in src.columns.values() %}
                    `{{ col.name }}` {{ col.data_type }}{%- if not loop.last %},{% endif %}
                    {%- endfor %}
                )
                ENGINE = Kafka(
                    {{ nc_name }},
                    kafka_topic_list = '{{ topic }}',
                    kafka_group_name = '{{ group_name }}'
                )
            {% endset %}
            {% do run_query(create_sql) %}
        {% endfor %}
    {% endif %}
{% endmacro %}
