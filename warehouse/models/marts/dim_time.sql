SELECT DISTINCT
    window_start,

    (window_start AT TIME ZONE 'UTC')::DATE
        AS full_date,

    EXTRACT(YEAR FROM
        window_start AT TIME ZONE 'UTC')::INT AS year,

    EXTRACT(MONTH FROM
        window_start AT TIME ZONE 'UTC')::INT AS month,

    EXTRACT(DAY FROM
        window_start AT TIME ZONE 'UTC')::INT AS day,

    EXTRACT(HOUR FROM
        window_start AT TIME ZONE 'UTC')::INT AS hour,

    EXTRACT(MINUTE FROM
        window_start AT TIME ZONE 'UTC')::INT AS minute,

    EXTRACT(ISODOW FROM
        window_start AT TIME ZONE 'UTC')::INT AS day_of_week,

    CASE
        WHEN EXTRACT(ISODOW FROM
            window_start AT TIME ZONE 'UTC') IN (6, 7)
        THEN TRUE
        ELSE FALSE
    END AS is_weekend

FROM {{ ref('stg_crypto_candles') }}
