"""Read the published CSVs in their declared column order."""
from pathlib import Path
from .storage import iter_source_rows


def source_archive(task, source):
    archive = source['csv']
    return Path(task['_directory']) / 'source_tables' / archive['file_name'], archive


def read_source(task, source):
    path, archive = source_archive(task, source)
    rows = list(iter_source_rows(path, source, archive))
    if len(rows) != archive.get('row_count', len(rows)):
        raise ValueError(f'Unexpected row count in {path}')
    return rows
