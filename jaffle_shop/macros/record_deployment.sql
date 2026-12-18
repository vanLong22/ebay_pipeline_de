{% macro record_deployment(commit_sha, deployed_by) %}
    {% if target.name != 'prod' %}
        {{ exceptions.raise_compiler_error("record_deployment must run with --target prod.") }}
    {% endif %}
    {% if commit_sha is none or commit_sha | length != 40 %}
        {{ exceptions.raise_compiler_error("commit_sha must be a 40-character Git SHA.") }}
    {% endif %}
    {% if deployed_by is none or deployed_by | length == 0 %}
        {{ exceptions.raise_compiler_error("deployed_by must not be empty.") }}
    {% endif %}

    {% set allowed_sha_chars = '0123456789abcdefABCDEF' %}
    {% for char in commit_sha %}
        {% if char not in allowed_sha_chars %}
            {{ exceptions.raise_compiler_error("commit_sha must contain only hexadecimal characters.") }}
        {% endif %}
    {% endfor %}
    {% set safe_actor = deployed_by | replace("'", "''") %}

    {% set deployment_sql %}
        MERGE INTO {{ target.database }}.OPS.DEPLOYMENTS AS target
        USING (
            SELECT
                '{{ commit_sha }}' AS COMMIT_SHA,
                '{{ target.name }}' AS ENVIRONMENT,
                '{{ safe_actor }}' AS DEPLOYED_BY
        ) AS source
        ON target.COMMIT_SHA = source.COMMIT_SHA
           AND target.ENVIRONMENT = source.ENVIRONMENT
        WHEN NOT MATCHED THEN INSERT
            (COMMIT_SHA, ENVIRONMENT, DEPLOYED_BY, DEPLOYED_AT)
        VALUES
            (source.COMMIT_SHA, source.ENVIRONMENT, source.DEPLOYED_BY,
             CURRENT_TIMESTAMP()::TIMESTAMP_NTZ)
    {% endset %}
    {% do run_query(deployment_sql) %}
{% endmacro %}
