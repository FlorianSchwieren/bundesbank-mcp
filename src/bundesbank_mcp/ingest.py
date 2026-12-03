"""Downloads the Bundesbank's time series through its SDMX web service.

  <raw>/dataflows.xml               the list of dataflows (tables)
  <raw>/structures/<dsd>.xml        a data structure with its codelists and
                                    concepts, German and English
  <raw>/latest/<flow>.xml           every series of a flow with its attributes
                                    (title, unit, comments) and only its newest
                                    observation, as SDMX generic data
  <raw>/data/<flow>.csv             every observation of a flow, SDMX-CSV with
                                    observation attributes only

The service sends no ETag or Last-Modified and ignores updatedAfter, so a
download can't be skipped by asking the server. Instead the latest file, which
is small, is fetched every run: if it is unchanged apart from its header, the
flow's data file is taken over from the previous snapshot, unless that one is
older than FULL_REFRESH_DAYS. Revisions of older values without a new
observation therefore show up within a week.

Three quirks decide the URLs: without a series key, detail and
lastNObservations are ignored and a flow comes with every attribute on every
row (gigabytes), so a key that matches every series is always given (see
series_key); the service rejects the key word 'all'; and format=sdmx_csv
selects CSV without an Accept header.
"""

import hashlib
import logging
import os
import re
from typing import Any

from bundesbank_mcp._core import cli
from bundesbank_mcp._core import download
from bundesbank_mcp._core import sdmx
from bundesbank_mcp._core import snapshot

logger = logging.getLogger(__name__)

HOST = 'api.statistiken.bundesbank.de'
API = f'https://{HOST}/rest'
DATAFLOWS_URL = f'{API}/metadata/dataflow/BBK'
DATAFLOWS_OUTPUT = 'dataflows.xml'
FULL_REFRESH_DAYS = 7

_SAFE_ID = re.compile(r'^[A-Za-z0-9_]{1,50}$')
_HEADER_END = b'</message:Header>'


def structure_url(structure_id: str) -> str:
    return (f'{API}/metadata/datastructure/BBK/{structure_id}'
            '?references=children')


def structure_output(structure_id: str) -> str:
    return f'structures/{structure_id}.xml'


def series_key(structure: sdmx.Structure) -> str | None:
    """Returns a series key that matches every series of a data structure.

    Empty positions match everything, so four dimensions give '...'. With one
    to three dimensions that key would be '', '.' or '..': no key at all, or a
    path segment that HTTP clients remove ('.') or resolve upwards ('..').
    There the first dimension's codes are listed instead, joined by '+'
    (SDMX for 'or'), as in 'A+M+Q.'. A code missing from the codelist would be
    missed, so this is used only where needed.

    Returns:
      The key, or None if no safe key exists.
    """
    count = len(structure.dimensions)
    if count >= 4:
        return '.' * (count - 1)
    codes = [c.code for c in structure.codes_for(structure.dimensions[0])
            ] if count else []
    if not codes or not all(is_safe_id(c) for c in codes):
        return None
    return '+'.join(codes) + '.' * (count - 1)


def latest_url(flow_id: str, key: str) -> str:
    return f'{API}/data/{flow_id}/{key}?lastNObservations=1'


def latest_output(flow_id: str) -> str:
    return f'latest/{flow_id}.xml'


def data_url(flow_id: str, key: str) -> str:
    return f'{API}/data/{flow_id}/{key}?format=sdmx_csv&detail=dataonly'


def data_output(flow_id: str) -> str:
    return f'data/{flow_id}.csv'


def table_url(flow_id: str) -> str:
    """Returns the dataflow's definition at the source, the table's citation
    URL. The data URL without a key would send gigabytes to whoever opens it."""
    return f'{API}/metadata/dataflow/BBK/{flow_id}'


def is_safe_id(identifier: str) -> bool:
    """Returns True if an id from the source may go into a URL and a path."""
    return bool(_SAFE_ID.match(identifier))


def content_fingerprint(path: str) -> str:
    """Returns a hash of a data message without its header, which carries
    the time it was prepared and changes on every request."""
    digest = hashlib.sha256()
    with open(path, 'rb') as message:
        start = message.read(1 << 16)
        end = start.find(_HEADER_END)
        digest.update(start[end + len(_HEADER_END):] if end >= 0 else start)
        for chunk in iter(lambda: message.read(1 << 20), b''):
            digest.update(chunk)
    return digest.hexdigest()


def _unchanged_since_previous(request: cli.IngestRequest,
                              snap: snapshot.Snapshot, output: str) -> bool:
    if request.previous_raw_dir is None or snap.previous_record(output) is None:
        return False
    previous = os.path.join(request.previous_raw_dir, output)
    return os.path.exists(previous) and content_fingerprint(
        previous) == content_fingerprint(snap.get_output_path(output))


def ingest(request: cli.IngestRequest) -> dict[str, Any]:
    """Downloads a snapshot and returns its summary."""
    snap = snapshot.Snapshot(request.raw_dir,
                             request.downloader,
                             previous_dir=request.previous_raw_dir,
                             max_bytes=request.max_bytes,
                             max_files=request.max_files)
    if snap.fetch(DATAFLOWS_URL, DATAFLOWS_OUTPUT) not in snapshot.OK_STATUSES:
        raise RuntimeError(f'Could not download {DATAFLOWS_URL}')
    with open(snap.get_output_path(DATAFLOWS_OUTPUT), 'rb') as flows_file:
        flows = sdmx.parse_dataflows(flows_file.read())
    logger.info('The Bundesbank lists %d dataflows', len(flows))
    rejected = []
    keys: dict[str, str | None] = {}
    reused = 0
    for flow in flows:
        if snap.limit_reached():
            break
        if not (is_safe_id(flow.flow_id) and is_safe_id(flow.structure_id)):
            rejected.append({
                'url': DATAFLOWS_URL,
                'status': 'rejected',
                'error': f'Unexpected ids {flow.flow_id!r}, '
                         f'{flow.structure_id!r}'
            })
            continue
        structure_id = flow.structure_id
        if structure_id not in keys:
            url, output = structure_url(structure_id), structure_output(
                structure_id)
            keys[structure_id] = None  # Unless it can be read.
            if snap.reuse_previous(url, output,
                                   FULL_REFRESH_DAYS) or (snap.fetch(
                                       url, output) in snapshot.OK_STATUSES):
                with open(snap.get_output_path(output), 'rb') as structure_file:
                    keys[structure_id] = series_key(
                        sdmx.parse_structure(structure_file.read()))
                if keys[structure_id] is None:
                    rejected.append({
                        'url': url,
                        'status': 'rejected',
                        'error': 'No series key matches every series'
                    })
        key = keys[structure_id]
        if key is None:
            continue
        output = latest_output(flow.flow_id)
        if snap.fetch(latest_url(flow.flow_id, key),
                      output) not in snapshot.OK_STATUSES:
            continue
        url = data_url(flow.flow_id, key)
        if _unchanged_since_previous(
                request, snap, output) and snap.reuse_previous(
                    url, data_output(flow.flow_id), FULL_REFRESH_DAYS):
            reused += 1
            continue
        if snap.fetch(url,
                      data_output(flow.flow_id)) == download.STATUS_DOWNLOADED:
            logger.info('Downloaded %s', flow.flow_id)
    summary = snap.summary()
    summary['problems'] += rejected
    summary['listed_dataflows'] = len(flows)
    summary['dataflows_unchanged'] = reused
    return summary
