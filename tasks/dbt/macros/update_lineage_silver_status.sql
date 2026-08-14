{% macro update_lineage_silver_status() %}
    UPDATE `{{ target.catalog }}`.audit.lineage AS lin
    SET
        silver_status       = 'SILVER_COMPLETE',
        silver_path         = '{{ this.database }}.{{ this.schema }}.{{ this.identifier }}',
        silver_processed_at = current_timestamp()
    WHERE lin.silver_status IS NULL
      AND lin.bronze_status = 'BRONZE_COMPLETE'
      AND lin.raw_adls_path IS NOT NULL
      AND EXISTS (
          SELECT 1
          FROM (
              SELECT _source_file FROM `{{ target.catalog }}`.bronze.form_990_raw
              WHERE _source_file IS NOT NULL
              UNION ALL
              SELECT _source_file FROM `{{ target.catalog }}`.bronze.form_990ez_raw
              WHERE _source_file IS NOT NULL
          ) _bronze
          WHERE _bronze._source_file LIKE CONCAT('%', lin.raw_adls_path)
      )
{% endmacro %}
