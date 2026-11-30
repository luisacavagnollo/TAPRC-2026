import csv
import io
import logging
import os
import re
from datetime import datetime, timezone

import azure.functions as func
import pyodbc
from azure.storage.filedatalake import DataLakeServiceClient

app = func.FunctionApp()

ITSM_TABLES = (
    "analista", "categoria", "chamado", "chamado_sla",
    "chamado_status_historico", "cliente_organizacao",
    "csat_avaliacao", "fila", "sla", "solicitante",
)

# A carga acontece na ordem das dependências entre tabelas.
ITSM_LOAD_ORDER = (
    "fila", "categoria", "cliente_organizacao", "sla",
    "analista", "solicitante", "chamado", "chamado_sla",
    "chamado_status_historico", "csat_avaliacao",
)

CSV_NULL = "__AZURE_SQL_NULL_9F31A2__"


def _required_setting(name):
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Variável de ambiente não configurada: {name}")
    return value


def _odbc_value(value):
    return "{" + value.replace("}", "}}") + "}"


def _sql_connection(prefix):
    # Origem: HOST, DATABASE, USER, PASSWORD
    # Destino: SQL_HOST, SQL_DATABASE, SQL_USER, SQL_PASSWORD
    def key(name):
        return f"{prefix}{name}"

    return (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={_odbc_value(_required_setting(key('HOST')))};"
        f"DATABASE={_odbc_value(_required_setting(key('DATABASE')))};"
        f"UID={_odbc_value(_required_setting(key('USER')))};"
        f"PWD={_odbc_value(_required_setting(key('PASSWORD')))};"
        "Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;"
    )


def _bronze_client():
    service = DataLakeServiceClient.from_connection_string(
        _required_setting("DATALAKE_CONNECTION_STRING")
    )
    return service.get_file_system_client("bronze")


def _quote(name):
    return "[" + name.replace("]", "]]") + "]"


def _to_csv(value):
    if value is None:
        return CSV_NULL
    if isinstance(value, str) and value == CSV_NULL:
        return CSV_NULL * 2
    return value


def _from_csv(value):
    if value == CSV_NULL:
        return None
    if value == CSV_NULL * 2:
        return CSV_NULL
    return value


def _extract_one(cursor, bronze, table, stamp):
    cursor.execute(f"SELECT * FROM [itsm].{_quote(table)}")
    columns = [col[0] for col in cursor.description]
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer)
    writer.writerow(columns)

    total = 0
    while True:
        rows = cursor.fetchmany(1000)
        if not rows:
            break
        for row in rows:
            writer.writerow([_to_csv(value) for value in row])
        total += len(rows)

    path = (
        f"{table}/{stamp:%Y/%m/%d}/"
        f"{table}_{stamp:%Y%m%d_%H%M%S}.csv"
    )
    bronze.get_file_client(path).upload_data(
        buffer.getvalue().encode("utf-8"), overwrite=True
    )
    buffer.close()
    logging.info("Origem itsm.%s: %d registros enviados para bronze/%s", table, total, path)
    if total == 0:
        logging.warning("Origem itsm.%s retornou ZERO registros; confira HOST/DATABASE e os dados da origem.", table)
    return total


@app.timer_trigger(
    schedule="0 0 4 * * *", arg_name="myTimer",
    run_on_startup=False, use_monitor=True,
)
def extract_itsm_tables(myTimer: func.TimerRequest) -> None:
    logging.info("Iniciando extração do banco de ORIGEM")
    bronze = _bronze_client()
    stamp = datetime.now(timezone.utc)
    failures = []
    total = 0

    with pyodbc.connect(_sql_connection("")) as conn:
        for table in ITSM_TABLES:
            cursor = conn.cursor()
            try:
                total += _extract_one(cursor, bronze, table, stamp)
            except Exception:
                logging.exception("Erro na extração de itsm.%s", table)
                failures.append(table)
            finally:
                cursor.close()

    if failures:
        raise RuntimeError("Extração incompleta: " + ", ".join(failures))
    logging.info("Extração concluída: %d tabelas, %d registros.", len(ITSM_TABLES), total)


def _latest_complete_batch(bronze):
    """Seleciona uma extração completa, com o mesmo horário nas dez tabelas."""
    available = {}
    for table in ITSM_TABLES:
        stamps = {}
        # Os caminhos são table/AAAA/MM/DD/table_AAAAMMDD_HHMMSS.csv.
        pattern = re.compile(rf"^{re.escape(table)}/\d{{4}}/\d{{2}}/\d{{2}}/{re.escape(table)}_(\d{{8}}_\d{{6}})\.csv$")
        for item in bronze.get_paths(path=table, recursive=True):
            match = pattern.fullmatch(item.name)
            if match:
                stamps[match.group(1)] = item.name
        available[table] = stamps

    common = set(available[ITSM_TABLES[0]])
    for table in ITSM_TABLES[1:]:
        common.intersection_update(available[table])
    if not common:
        raise RuntimeError("Não existe um conjunto completo de 10 CSVs com o mesmo timestamp no Bronze.")

    stamp = max(common)
    return stamp, {table: available[table][stamp] for table in ITSM_TABLES}


def _target_metadata(cursor, table):
    cursor.execute(
        """
        SELECT c.name, c.is_identity, c.is_computed, t.name AS sql_type
        FROM sys.columns c
        JOIN sys.tables tb ON tb.object_id = c.object_id
        JOIN sys.schemas s ON s.schema_id = tb.schema_id
        JOIN sys.types t ON t.user_type_id = c.user_type_id
        WHERE s.name = 'itsm' AND tb.name = ?
        ORDER BY c.column_id
        """,
        table,
    )
    cols = cursor.fetchall()
    if not cols:
        raise RuntimeError(f"Tabela de destino itsm.{table} não encontrada")

    writable = [r[0] for r in cols if not r[2] and r[3] not in ("timestamp", "rowversion")]
    identity = [r[0] for r in cols if r[1]]

    cursor.execute(
        """
        SELECT c.name
        FROM sys.indexes i
        JOIN sys.tables tb ON tb.object_id = i.object_id
        JOIN sys.schemas s ON s.schema_id = tb.schema_id
        JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
        JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
        WHERE i.is_primary_key = 1 AND s.name = 'itsm' AND tb.name = ?
        ORDER BY ic.key_ordinal
        """,
        table,
    )
    pk = [r[0] for r in cursor.fetchall()]
    if not pk:
        raise RuntimeError(f"Tabela itsm.{table} não possui chave primária; carga interrompida para evitar duplicatas")
    return writable, identity, pk


def _load_one(cursor, bronze, table, path):
    data = bronze.get_file_client(path).download_file().readall().decode("utf-8-sig")
    reader = csv.DictReader(io.StringIO(data, newline=""))
    if not reader.fieldnames:
        raise RuntimeError(f"CSV sem cabeçalho: {path}")

    writable, identity, pk = _target_metadata(cursor, table)
    missing = set(writable) - set(reader.fieldnames)
    if missing:
        raise RuntimeError(f"CSV de {table} sem colunas obrigatórias: {sorted(missing)}")

    columns = [c for c in writable if c in reader.fieldnames]
    update_cols = [c for c in columns if c not in pk and c not in identity]
    table_sql = f"[itsm].{_quote(table)}"
    where_sql = " AND ".join(f"{_quote(c)} = ?" for c in pk)
    select_sql = f"SELECT TOP (1) 1 FROM {table_sql} WHERE {where_sql}"
    update_sql = (
        f"UPDATE {table_sql} SET "
        + ", ".join(f"{_quote(c)} = ?" for c in update_cols)
        + f" WHERE {where_sql}"
    ) if update_cols else None
    insert_sql = (
        f"INSERT INTO {table_sql} (" + ", ".join(_quote(c) for c in columns) + ") "
        + "VALUES (" + ", ".join("?" for _ in columns) + ")"
    )

    enabled = bool(identity)
    inserts = 0
    updates = 0
    count = 0
    if enabled:
        cursor.execute(f"SET IDENTITY_INSERT {table_sql} ON")
    try:
        for raw in reader:
            if None in raw:
                raise RuntimeError(f"CSV de {table} possui colunas extras ou linha inválida")
            row = {key: _from_csv(value) for key, value in raw.items()}
            if any(row.get(key) is None for key in pk):
                raise RuntimeError(f"CSV de {table} contém chave primária nula")
            key_values = [row[key] for key in pk]
            cursor.execute(select_sql, *key_values)
            exists = cursor.fetchone() is not None
            if exists:
                if update_sql:
                    cursor.execute(update_sql, *([row[c] for c in update_cols] + key_values))
                updates += 1
            else:
                cursor.execute(insert_sql, *[row[c] for c in columns])
                inserts += 1
            count += 1
    finally:
        if enabled:
            cursor.execute(f"SET IDENTITY_INSERT {table_sql} OFF")
    logging.info("Destino itsm.%s: %d registros no CSV; %d inseridos; %d existentes atualizados", table, count, inserts, updates)


@app.timer_trigger(
    schedule="0 0 5 * * *", arg_name="myTimer",
    run_on_startup=False, use_monitor=True,
)
def load_itsm_tables(myTimer: func.TimerRequest) -> None:
    logging.info("Iniciando carga do Bronze para o SQL de DESTINO")
    bronze = _bronze_client()
    stamp, paths = _latest_complete_batch(bronze)
    logging.info("Lote completo selecionado: %s", stamp)

    with pyodbc.connect(_sql_connection("SQL_"), autocommit=False) as conn:
        cursor = conn.cursor()
        try:
            for table in ITSM_LOAD_ORDER:
                _load_one(cursor, bronze, table, paths[table])
            conn.commit()
        except Exception:
            conn.rollback()
            logging.exception("Carga cancelada; transação revertida")
            raise
        finally:
            cursor.close()
    logging.info("Carga do lote %s concluída com sucesso", stamp)
