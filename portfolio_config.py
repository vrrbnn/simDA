"""Environment-only configuration; import is safe without network or credentials."""
import os
import re

def _required(name):
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Задайте переменную окружения {name}; см. .env.example")
    return value

def source_database():
    name = os.environ.get('CLICKHOUSE_DATABASE', 'simulator_20260520')
    if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', name):
        raise ValueError('Некорректное имя CLICKHOUSE_DATABASE')
    return name

def output_table():
    name = _required('CLICKHOUSE_OUTPUT_TABLE')
    if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*',name):
        raise ValueError('CLICKHOUSE_OUTPUT_TABLE должен иметь вид database.table')
    return name

def get_connection(write=False):
    host = _required('CLICKHOUSE_HOST').rstrip('/')
    if not host.startswith(('https://','http://')):
        raise ValueError('CLICKHOUSE_HOST должен начинаться с http:// или https://')
    prefix = 'CLICKHOUSE_WRITE_' if write else 'CLICKHOUSE_'
    return {'host': host, 'user': _required(prefix+'USER'),
            'password': _required(prefix+'PASSWORD'), 'database': source_database()}
