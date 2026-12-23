SET allow_experimental_morph_storage = 1;

SELECT name FROM system.table_engines WHERE name = 'Morph';

-- There is no built-in endpoint, and the server of the tests has none in its configuration:
-- the token must not be sent to a host that nobody has named.
CREATE TABLE morph_storage_engine (x UInt64) ENGINE = Morph('bucket-id', 'token', '**', 'Parquet'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM morph('bucket-id', 'token', 'file.parquet', 'Parquet', 'x UInt64'); -- { serverError BAD_ARGUMENTS }

-- Empty bucket must fail fast, before any HTTP call is attempted.
SELECT * FROM morph('', 'token', '**', 'Parquet', 'x UInt64'); -- { serverError BAD_ARGUMENTS }

SELECT * FROM morph('bucket-id', 'token', 'file.parquet', 'Parquet', 'x UInt64', 'gzip', 'extra'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
