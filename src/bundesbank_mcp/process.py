"""Builds one table per Bundesbank dataflow from a raw snapshot.

Each table has a column 'series' with the full Bundesbank series key (such as
BBEX3.D.USD.EUR.BB.AC.000); its codes carry the series titles in German and
English, and notes with the unit and the Bundesbank's comments, so find_tables
finds a single series by its title. Then come the flow's dimensions (in key
order, named like the source's dimension ids in lower case), time, value, the
observation status as flag, and the series' unit and unit multiplier.

Values are as published: value * 10^unit_mult in the series unit.
"""

import dataclasses
import logging
import os
from typing import Any

import duckdb
from defusedxml import ElementTree as SafeET
from bundesbank_mcp._core import sdmx
from bundesbank_mcp._core import snapshot
from bundesbank_mcp._core import table_index
from bundesbank_mcp._core import tables

from bundesbank_mcp import ingest

logger = logging.getLogger(__name__)

PROCESSOR_VERSION = '1'

_RESERVED = ('series', 'time', 'value', 'flag', 'unit', 'unit_mult')
_TITLE = ('BBK_TITLE', 'TITLE')
_TITLE_EN = ('BBK_TITLE_ENG', 'TITLE_ENG')
_UNIT = ('BBK_UNIT', 'UNIT')
_UNIT_MULT = ('BBK_UNIT_MULT', 'UNIT_MULT')
_NOTES = (('Kommentar', ('BBK_COMM_GEN',)), ('Methodik', ('BBK_COMM_METH',)),
          ('Quelle', ('BBK_COMM_SRC',)))


def _first(attributes: dict[str, str], names: tuple[str, ...]) -> str:
    # Titles are padded with spaces at the source.
    return next((sdmx.clean(attributes[n]) for n in names if attributes.get(n)),
                '')


def _sql_string(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def read_series(flow_id: str,
                latest_path: str) -> tuple[list[tables.Code], list[list[str]]]:
    """Returns the series of a flow as codes, and (series, unit, unit_mult)
    rows to join to the observations."""
    codes, rows = [], []
    for series in sdmx.iter_generic_series(latest_path):
        key = '.'.join([flow_id] + [value for _, value in series.key])
        attributes = series.attributes
        unit = _first(attributes, _UNIT)
        notes = [f'Einheit: {unit}'] if unit else []
        notes += [
            f'{label}: {_first(attributes, names)}' for label, names in _NOTES
            if _first(attributes, names)
        ]
        codes.append(
            tables.Code(key, _first(attributes, _TITLE),
                        _first(attributes, _TITLE_EN), '\n'.join(notes)))
        rows.append([key, unit, _first(attributes, _UNIT_MULT)])
    return codes, rows


def read_csv_header(path: str) -> list[str]:
    """Returns the column names of an SDMX-CSV file, without the BOM."""
    with open(path, encoding='utf-8-sig') as csv_file:
        return csv_file.readline().rstrip('\r\n').split(';')


def build_flow(writer: table_index.TableWriter, raw_dir: str,
               flow: sdmx.Dataflow, files: dict[str, Any]) -> tables.TableInfo:
    """Converts one dataflow and adds it to the build.

    Raises:
      ValueError: The files don't fit together.
      duckdb.Error: The conversion failed.
    """
    with open(os.path.join(raw_dir, ingest.structure_output(flow.structure_id)),
              'rb') as structure_file:
        structure = sdmx.parse_structure(structure_file.read())
    data_path = os.path.join(raw_dir, ingest.data_output(flow.flow_id))
    header = read_csv_header(data_path)
    dimensions = structure.dimensions
    missing = [
        d.component_id for d in dimensions if d.component_id not in header
    ] + [c for c in (structure.time_dimension, 'OBS_VALUE') if c not in header]
    if missing:
        raise ValueError(f'{flow.flow_id}: columns missing from the CSV: '
                         f'{missing}')
    names = [d.component_id.lower() for d in dimensions]
    if len(set(names)) != len(names) or set(names) & set(_RESERVED):
        raise ValueError(f'{flow.flow_id}: unusable dimension ids {names}')

    series_codes, series_rows = read_series(
        flow.flow_id, os.path.join(raw_dir, ingest.latest_output(flow.flow_id)))
    attributes = {a.component_id: a for a in structure.attributes}

    def attribute_codes(ids: tuple[str, ...]) -> list[tables.Code]:
        for attribute_id in ids:
            if attribute_id in attributes:
                return structure.codes_for(attributes[attribute_id])
        return []

    columns = [
        tables.Column(
            'series', tables.DIMENSION, 'Zeitreihe', 'Time series',
            'Bundesbank series key. Its label is the series title; its notes '
            'give the unit and the Bundesbank\'s comments.')
    ]
    columns += [
        tables.Column(name, tables.DIMENSION, d.label, d.label_en)
        for name, d in zip(names, dimensions)
    ]
    columns += [
        tables.Column(
            'time', tables.TIME, 'Zeit', 'Time',
            'Period as published: 2026, 2026-S1, 2026-Q3, 2026-11 or '
            '2026-11-30, depending on the frequency.'),
        tables.Column(
            'value', tables.VALUE, 'Wert', 'Value',
            'As published: value * 10^unit_mult, in the series unit.'),
        tables.Column('flag', tables.FLAG, 'Wertekennzeichen',
                      'Observation status'),
        tables.Column('unit', tables.ATTRIBUTE, 'Einheit', 'Unit'),
        tables.Column('unit_mult', tables.ATTRIBUTE, 'Einheitenmultiplikator',
                      'Unit multiplier',
                      'Power of ten: 3 means thousands, 6 millions.'),
    ]
    codes = {'series': series_codes}
    codes.update({
        name: structure.codes_for(d) for name, d in zip(names, dimensions)
    })
    codes['flag'] = attribute_codes(('OBS_STATUS',))
    codes['unit_mult'] = attribute_codes(_UNIT_MULT)

    keys = ', '.join(f'd.{_quote(d.component_id)}' for d in dimensions)
    series_expr = f"{_sql_string(flow.flow_id + '.')} || concat_ws('.', {keys})"
    flag = 'd."OBS_STATUS"' if 'OBS_STATUS' in header else 'NULL'
    value = 'TRY_CAST(d."OBS_VALUE" AS DOUBLE)'
    selected = ', '.join(f'd.{_quote(d.component_id)} AS {_quote(name)}'
                         for name, d in zip(names, dimensions))
    csv_names = '[' + ', '.join(_sql_string(n) for n in header) + ']'
    select_sql = (
        f'SELECT {series_expr} AS series, {selected}, '
        f'd.{_quote(structure.time_dimension)} AS time, {value} AS value, '
        f'{flag} AS flag, m.unit, m.unit_mult '
        f'FROM read_csv({_sql_string(data_path)}, delim = \';\', '
        f'header = true, names = {csv_names}, all_varchar = true, '
        "quote = '\"', escape = '\"') d "
        f'LEFT JOIN series_meta m ON m.series = {series_expr} '
        f'WHERE {value} IS NOT NULL OR {flag} IS NOT NULL')
    fingerprint = table_index.fingerprint_of(
        files[ingest.data_output(flow.flow_id)]['sha256'],
        files[ingest.structure_output(flow.structure_id)]['sha256'])
    info = tables.TableInfo(flow.flow_id,
                            flow.name,
                            flow.name_en,
                            description=flow.description,
                            source_url=ingest.table_url(flow.flow_id))
    return writer.add_table(
        info,
        columns,
        codes,
        select_sql,
        fingerprint,
        lookups={'series_meta': (['series', 'unit', 'unit_mult'], series_rows)})


def process(raw_dir: str, build_dir: str) -> dict[str, Any]:
    """Builds the tables of a raw snapshot.

    Raises:
      RuntimeError: Not a single dataflow could be built.
    """
    files = snapshot.load_metadata(raw_dir)['files']
    with open(os.path.join(raw_dir, ingest.DATAFLOWS_OUTPUT),
              'rb') as flows_file:
        flows = sdmx.parse_dataflows(flows_file.read())
    writer = table_index.TableWriter(build_dir)
    problems = []
    built = 0
    for flow in flows:
        if not (ingest.is_safe_id(flow.flow_id) and
                ingest.is_safe_id(flow.structure_id)):
            continue
        info = tables.TableInfo(flow.flow_id,
                                flow.name,
                                flow.name_en,
                                description=flow.description,
                                source_url=ingest.table_url(flow.flow_id))
        needed = (ingest.structure_output(flow.structure_id),
                  ingest.latest_output(flow.flow_id),
                  ingest.data_output(flow.flow_id))
        absent = [n for n in needed if n not in files]
        if absent:
            problems.append({
                'table_id': flow.flow_id,
                'error': f'missing '
                         f'{", ".join(absent)}'
            })
            writer.add_unavailable(
                dataclasses.replace(
                    info, notes='Die Daten fehlen in diesem Download.'))
            continue
        try:
            stored = build_flow(writer, raw_dir, flow, files)
        except (ValueError, OSError, SafeET.ParseError, duckdb.Error) as e:
            logger.warning('%s: %s', flow.flow_id, e)
            problems.append({'table_id': flow.flow_id, 'error': str(e)[:500]})
            writer.add_unavailable(
                dataclasses.replace(
                    info, notes='Die Daten konnten nicht verarbeitet werden.'))
            continue
        built += 1
        logger.info('%s: %d observations', flow.flow_id, stored.row_count)
    counts = writer.close()
    if flows and not built:
        raise RuntimeError(f'{len(problems)} of {len(flows)} dataflows failed; '
                           f'first: {problems[:1]}')
    return {**counts, 'problems': problems}
