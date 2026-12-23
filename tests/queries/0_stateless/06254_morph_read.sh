#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Parquet

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Reads Parquet files through the `Morph` table engine and the `morph` table function from a mock
# of a Morph server (06254_morph_read.python): the listing with pages, byte ranges, globs,
# the token in the requests and out of the logs, and the experimental setting.

BUCKET="bucket"
TOKEN="morph-secret-token-${CLICKHOUSE_TEST_UNIQUE_NAME}"
COLLECTION="morph_${CLICKHOUSE_DATABASE}"
WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
FILES_DIR="${WORK_DIR}/files"
PORT_FILE="${WORK_DIR}/port"

rm -rf "${WORK_DIR}"
mkdir -p "${FILES_DIR}/dir"

write_file()
{
    ${CLICKHOUSE_LOCAL} --query "
        SELECT number AS id, toString(number) AS s FROM numbers($2, $3)
        INTO OUTFILE '${FILES_DIR}/$1' FORMAT Parquet
        SETTINGS output_format_parquet_row_group_size = 2000"
}
write_file "a.parquet" 0 10000
write_file "dir/b.parquet" 10000 5000
write_file "dir/c.parquet" 20000 5000

python3 "${CUR_DIR}/06254_morph_read.python" "${FILES_DIR}" "${BUCKET}" "${TOKEN}" "${PORT_FILE}" &
SERVER_PID=$!

cleanup()
{
    kill "${SERVER_PID}" 2>/dev/null
    wait "${SERVER_PID}" 2>/dev/null
    ${CLICKHOUSE_CLIENT} --query "DROP NAMED COLLECTION IF EXISTS ${COLLECTION}"
    rm -rf "${WORK_DIR}"
}
trap cleanup EXIT

for _ in $(seq 1 300)
do
    [ -s "${PORT_FILE}" ] && break
    sleep 0.1
done
ENDPOINT="http://127.0.0.1:$(cat "${PORT_FILE}")"

MORPH_CLIENT="${CLICKHOUSE_CLIENT} --allow_experimental_morph_storage 1"

# The name of the error of a failed query. The second argument is the value of the experimental setting.
error_of()
{
    ${CLICKHOUSE_CLIENT} --allow_experimental_morph_storage "${2:-1}" --query "$1" 2>&1 | grep -o -m1 -E 'FILE_DOESNT_EXIST|BAD_ARGUMENTS|SUPPORT_IS_DISABLED|RECEIVED_ERROR_FROM_REMOTE_IO_SERVER|AUTHENTICATION_FAILED' || echo "no expected error"
}

stat()
{
    ${CLICKHOUSE_CURL} -sS "${ENDPOINT}/stats" | ${CLICKHOUSE_LOCAL} --input-format JSONEachRow --query "SELECT $1 FROM table"
}

${CLICKHOUSE_CLIENT} --query "DROP NAMED COLLECTION IF EXISTS ${COLLECTION}"
${CLICKHOUSE_CLIENT} --query "CREATE NAMED COLLECTION ${COLLECTION} AS bucket = '${BUCKET}', token = '${TOKEN}', endpoint = '${ENDPOINT}', format = 'Parquet'"

echo "--- one file by its name"
${MORPH_CLIENT} --query "SELECT count(), sum(id) FROM morph(${COLLECTION}, path = 'a.parquet')"

echo "--- files by a glob"
${MORPH_CLIENT} --query "SELECT count(), sum(id) FROM morph(${COLLECTION}, path = 'dir/*.parquet')"

echo "--- all the files, the listing has two pages"
${MORPH_CLIENT} --query "SELECT count(), sum(id), uniqExact(_file) FROM morph(${COLLECTION})"
stat "listing_pages_with_cursor > 0"

echo "--- a filter"
${MORPH_CLIENT} --query "SELECT _file, id, s FROM morph(${COLLECTION}) WHERE id = 12345"
${MORPH_CLIENT} --query "SELECT count() FROM morph(${COLLECTION}, path = 'a.parquet') WHERE id >= 8000 AND s LIKE '%7'"

echo "--- a file that does not exist"
error_of "SELECT count() FROM morph(${COLLECTION}, path = 'nope.parquet')"
${MORPH_CLIENT} --query "SELECT count() FROM morph(${COLLECTION}, path = 'nope.parquet', structure = 'id UInt64') SETTINGS morph_ignore_file_doesnt_exist = 1"

echo "--- no file matches"
${MORPH_CLIENT} --query "SELECT count() FROM morph(${COLLECTION}, path = 'nope/*.parquet', structure = 'id UInt64')"
error_of "SELECT count() FROM morph(${COLLECTION}, path = 'nope/*.parquet', structure = 'id UInt64') SETTINGS morph_throw_on_zero_files_match = 1"

echo "--- an incomplete listing"
error_of "SELECT count() FROM morph(${COLLECTION}, path = 'incomplete/*.parquet', structure = 'id UInt64')"

echo "--- the columns cache"
for _ in 1 2
do
    ${MORPH_CLIENT} --query "SELECT sum(id) FROM morph(${COLLECTION}, path = 'a.parquet') SETTINGS use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1, log_comment = 'morph_columns_cache'"
done
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} --query "
    SELECT sum(ProfileEvents['ColumnsCacheHits']) > 0 FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday()
        AND type = 'QueryFinish' AND log_comment = 'morph_columns_cache'"

echo "--- the table engine"
${MORPH_CLIENT} --query "CREATE TABLE morph_by_collection ENGINE = Morph(${COLLECTION}, path = 'dir/*.parquet')"
${MORPH_CLIENT} --query "SELECT count(), min(id), max(id) FROM morph_by_collection"

echo "--- the files are read, and every request had the token"
stat "reads > 0, unauthorized"

echo "--- the token is not shown"
${MORPH_CLIENT} --query "SHOW CREATE TABLE morph_by_collection" | grep -c -F "${TOKEN}"
# With positional arguments the endpoint is taken from the server configuration, which has none in the
# tests, so the query fails. The query is printed with the error: the token must be hidden in it.
POSITIONAL="CREATE TABLE morph_by_arguments (id UInt64) ENGINE = Morph('${BUCKET}', '${TOKEN}', 'a.parquet', 'Parquet')"
${MORPH_CLIENT} --query "${POSITIONAL}" 2>&1 | grep -c -F "${TOKEN}"
${MORPH_CLIENT} --query "${POSITIONAL}" 2>&1 | grep -o -m1 -F "[HIDDEN]"
error_of "${POSITIONAL}"
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
# The token is split in this query, so the query does not find itself.
${CLICKHOUSE_CLIENT} --query "
    SELECT count() FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday()
        AND query LIKE concat('%morph-secret', '-token-%')"

echo "--- an unknown key of a named collection"
error_of "SELECT count() FROM morph(${COLLECTION}, url = 'http://127.0.0.1:1')"

echo "--- a wrong token"
error_of "SELECT count() FROM morph(${COLLECTION}, token = 'wrong', path = 'a.parquet')" > /dev/null
stat "unauthorized > 0"

echo "--- the experimental setting"
error_of "SELECT count() FROM morph(${COLLECTION}, path = 'a.parquet')" 0
error_of "CREATE TABLE morph_not_allowed (id UInt64) ENGINE = Morph('${BUCKET}', '${TOKEN}', '**', 'Parquet')" 0
# A table created before is read without the setting.
${CLICKHOUSE_CLIENT} --allow_experimental_morph_storage 0 --query "SELECT count() FROM morph_by_collection"

${CLICKHOUSE_CLIENT} --query "DROP TABLE morph_by_collection"
