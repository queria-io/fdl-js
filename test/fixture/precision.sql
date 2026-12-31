-- Run from test/fixture with DuckDB.
COPY (
  SELECT * FROM (VALUES
    ('90071992547409.93'::DECIMAL(18,2), '-1234567890123456789012345678.0000000500'::DECIMAL(38,10), make_timestamp(-1), make_timestamptz(1709200862123457)),
    (9.99, '0.0000000001', make_timestamp(1), make_timestamptz(1709200862123458)),
    (10.00, '-0.0000000001', make_timestamp(2), make_timestamptz(1709200862123459)),
    (NULL, NULL, NULL, NULL)
  ) v(amount, wide, stamp, instant)
) TO 'precision.parquet' (FORMAT PARQUET, FIELD_IDS 'auto');
