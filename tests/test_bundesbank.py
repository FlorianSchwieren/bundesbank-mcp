"""Tests for ingest, processing and the server of bundesbank-mcp."""

import asyncio
import pathlib

import pytest
import requests
from bundesbank_mcp._core import cli
from bundesbank_mcp._core import conformance
from bundesbank_mcp._core import datadir
from bundesbank_mcp._core import download
from bundesbank_mcp._core import sdmx
from bundesbank_mcp._core import snapshot
from bundesbank_mcp._core import table_index
from bundesbank_mcp._core import tables
from mcp import Client

from bundesbank_mcp import ingest
from bundesbank_mcp import process
from bundesbank_mcp import server

TESTDATA = pathlib.Path(__file__).parent / 'testdata'
STRUCTURE = (TESTDATA / 'structure.xml').read_bytes()
LATEST = (TESTDATA / 'latest.xml').read_bytes()
DATA = (TESTDATA / 'data.csv').read_bytes()
ROBOTS = f'https://{ingest.HOST}/robots.txt'


class FakeResponse:

    def __init__(self, status_code=200, body=b''):
        self.status_code = status_code
        self.body = body
        self.headers = {}

    def iter_content(self, _):
        yield self.body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(str(self.status_code))

    def close(self):
        pass


class FakeSession:
    """The Bundesbank service: TESTFLOW works, NOGERMAN's latest file fails."""

    def __init__(self, latest=LATEST, prepared='2026-12-01'):
        self.responses = {
            ROBOTS:
                FakeResponse(404),
            ingest.DATAFLOWS_URL:
                FakeResponse(body=STRUCTURE),
            ingest.structure_url('TEST_DSD'):
                FakeResponse(body=STRUCTURE),
            ingest.latest_url('TESTFLOW', 'M+A.'):
                FakeResponse(body=latest.replace(b'PREPARED', prepared.encode())
                            ),
            ingest.data_url('TESTFLOW', 'M+A.'):
                FakeResponse(body=DATA),
        }
        self.urls = []

    def get(self, url, **_):
        self.urls.append(url)
        return self.responses.get(url, FakeResponse(404))


def run_ingest(raw, previous=None, session=None):
    session = session or FakeSession()
    downloader = download.Downloader('test', host_delay_secs=0, session=session)
    summary = ingest.ingest(
        cli.IngestRequest(raw_dir=str(raw),
                          previous_raw_dir=str(previous) if previous else None,
                          downloader=downloader,
                          max_files=None,
                          max_bytes=None))
    return summary, session


def make_structure(dimension_codes):
    return sdmx.Structure(dimensions=[
        sdmx.Component(f'D{i}', '', '', f'CL{i}')
        for i in range(len(dimension_codes))
    ],
                          time_dimension='TIME_PERIOD',
                          attributes=[],
                          codelists={
                              f'CL{i}': [tables.Code(c) for c in codes]
                              for i, codes in enumerate(dimension_codes)
                          })


def test_series_key_never_is_a_dot_segment():
    assert ingest.series_key(make_structure([['A']] * 6)) == '.....'
    assert ingest.series_key(make_structure([['A']] * 4)) == '...'
    assert ingest.series_key(make_structure([['A', 'Q'], ['X'], []])) == 'A+Q..'
    assert ingest.series_key(make_structure([['A', 'M'], []])) == 'A+M.'
    assert ingest.series_key(make_structure([['A']])) == 'A'
    assert ingest.series_key(make_structure([[], ['X']])) is None
    assert ingest.series_key(make_structure([['../x'], ['X']])) is None
    assert ingest.series_key(make_structure([])) is None
    assert ingest.data_url('BBEX3', '.....') == (
        f'{ingest.API}/data/BBEX3/.....?format=sdmx_csv&detail=dataonly')


def test_ingest_downloads_and_reports_failed_flows(tmp_path):
    summary, session = run_ingest(tmp_path / '2026-12-01')
    assert summary['listed_dataflows'] == 2
    files = snapshot.load_metadata(str(tmp_path / '2026-12-01'))['files']
    assert set(files) == {
        'dataflows.xml', 'structures/TEST_DSD.xml', 'latest/TESTFLOW.xml',
        'data/TESTFLOW.csv'
    }
    assert [p['url'] for p in summary['problems']
           ] == [ingest.latest_url('NOGERMAN', 'M+A.')]
    # The structure both flows share is fetched once.
    assert session.urls.count(ingest.structure_url('TEST_DSD')) == 1


def test_unchanged_flow_is_taken_over(tmp_path):
    first = tmp_path / '2026-12-01'
    run_ingest(first)
    # Only the header changed: the data is not downloaded again.
    summary, session = run_ingest(tmp_path / '2026-12-02', first,
                                  FakeSession(prepared='2026-12-02'))
    assert summary['dataflows_unchanged'] == 1
    assert ingest.data_url('TESTFLOW', 'M+A.') not in session.urls
    assert ingest.structure_url('TEST_DSD') not in session.urls
    assert (tmp_path / '2026-12-02' / 'data' /
            'TESTFLOW.csv').read_bytes() == (DATA)
    # A new observation: the data is downloaded.
    changed = LATEST.replace(b'value="2.5"', b'value="2.6"')
    summary, session = run_ingest(tmp_path / '2026-12-03',
                                  tmp_path / '2026-12-02',
                                  FakeSession(latest=changed))
    assert summary['dataflows_unchanged'] == 0
    assert ingest.data_url('TESTFLOW', 'M+A.') in session.urls


def test_rejects_unsafe_ids(tmp_path):
    session = FakeSession()
    session.responses[ingest.DATAFLOWS_URL] = FakeResponse(
        body=STRUCTURE.replace(b'id="TESTFLOW"', b'id="../evil"'))
    summary, _ = run_ingest(tmp_path / 'raw', session=session)
    assert any(p['status'] == 'rejected' for p in summary['problems'])
    assert not any('evil' in url for url in session.urls[2:])


@pytest.fixture(scope='module')
def build(tmp_path_factory):
    root = tmp_path_factory.mktemp('bb')
    run_ingest(root / 'raw')
    build_dir = root / 'build'
    build_dir.mkdir()
    result = process.process(str(root / 'raw'), str(build_dir))
    return build_dir, result


class TestProcess:

    def test_counts_and_problems(self, build):
        _, result = build
        assert result['tables'] == 2 and result['tables_not_downloaded'] == 1
        assert result['observations'] == 3
        assert result['problems'][0]['table_id'] == 'NOGERMAN'

    def test_conformance(self, build):
        store = table_index.DuckdbTableStore(str(build[0]))
        conformance.check_table_store(store,
                                      table_id='TESTFLOW',
                                      column='series',
                                      search_term='Umlaufsrendite')

    def test_rows_units_and_labels(self, build):
        store = table_index.DuckdbTableStore(str(build[0]))
        result = store.query(
            'SELECT series, freq, item, time, value, flag, unit, unit_mult '
            'FROM TESTFLOW ORDER BY series, time', 10)
        assert result.rows == [
            ['TESTFLOW.A.HYPO', 'A', 'HYPO', '2025', 3.9, None, '% p.a.', '0'],
            [
                'TESTFLOW.M.UMLR', 'M', 'UMLR', '2026-10', 2.4, None, '% p.a.',
                '0'
            ],
            [
                'TESTFLOW.M.UMLR', 'M', 'UMLR', '2026-11', 2.5, 'P', '% p.a.',
                '0'
            ],
        ]
        series, _ = store.codes('TESTFLOW', 'series', None, 0, 10)
        assert series[0].label_en == ('Yield on debt securities outstanding / '
                                      'monthly average')
        assert series[0].notes == ('Einheit: % p.a.\n'
                                   'Kommentar: Ab 1999 neue Abgrenzung.')
        flags, _ = store.codes('TESTFLOW', 'flag', None, 0, 10)
        assert flags[0].label == 'Vorläufig'
        hits = store.search('Yield debt securities', 3)
        matched = [(m.column, m.code) for m in hits[0].matching_codes]
        assert ('series', 'TESTFLOW.M.UMLR') in matched

    def test_fails_when_nothing_builds(self, tmp_path):
        raw = tmp_path / 'raw'
        session = FakeSession()
        session.responses[ingest.data_url(
            'TESTFLOW', 'M+A.')] = FakeResponse(body=b'DATAFLOW;X\n')
        run_ingest(raw, session=session)
        build_dir = tmp_path / 'build'
        build_dir.mkdir()
        with pytest.raises(RuntimeError, match='2 of 2'):
            process.process(str(raw), str(build_dir))


def call(mcp_server, tool, arguments=None):

    async def run():
        async with Client(mcp_server) as client:
            return await client.call_tool(tool, arguments or {})

    return asyncio.run(run())


def test_server(tmp_path):
    data = datadir.DataDir(str(tmp_path))
    run_ingest(data.raw_dir('2026-12-01'))
    with data.new_build('2026-12-01') as build_dir:
        datadir.write_build_info(
            build_dir, process.process(data.raw_dir('2026-12-01'), build_dir))
    data.set_current('2026-12-01')
    mcp_server = server.build_server(data)
    found = call(mcp_server, 'find_tables', {
        'query': 'Umlaufsrendite'
    }).structured_content['results']
    assert found[0]['table_id'] == 'TESTFLOW'
    rows = call(
        mcp_server, 'query_sql', {
            'sql': "SELECT value FROM TESTFLOW WHERE series = "
                   "'TESTFLOW.M.UMLR' ORDER BY time DESC LIMIT 1"
        }).structured_content
    assert rows['rows'] == [[2.5]]
    assert rows['citations'][0] == {
        'id': 'bundesbank:TESTFLOW@2026-12-01',
        'snapshot_date': '2026-12-01',
        'source_url': f'{ingest.API}/metadata/dataflow/BBK/TESTFLOW'
    }
    status = call(mcp_server, 'source_status').structured_content
    assert status['builds'][0]['tables'] == 2
