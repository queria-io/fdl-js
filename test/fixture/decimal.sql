-- Run from test/fixture with DuckDB.
COPY (
  SELECT * FROM (VALUES
    ('90071992547409.93'::DECIMAL(18,2), -0.01::DECIMAL(9,2),
     '-999999999999999999999999999999.99999999'::DECIMAL(38,8),
     {'amount': [0.00::DECIMAL(9,2), NULL, 1.20]}, MAP { 'a': 10::DECIMAL(9,0) }),
    (NULL, NULL, NULL, NULL, NULL),
    ('-90071992547409.93', 0.10, '0.00000001',
     {'amount': [-0.01]}, MAP { 'b': -12 })
  ) v(amount, tax, balance, details, counts)
) TO 'decimal.parquet' (FORMAT PARQUET, FIELD_IDS 'auto');
