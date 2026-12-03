"""The MCP server: table tools, status and resources for Bundesbank series."""

import importlib.resources

from bundesbank_mcp._core import builds
from bundesbank_mcp._core import datadir
from bundesbank_mcp._core import table_index
from bundesbank_mcp._core import tables
from mcp.server.mcpserver import MCPServer

import bundesbank_mcp
from bundesbank_mcp import ingest

NAME = 'bundesbank'

INSTRUCTIONS = """\
Time series of the Deutsche Bundesbank from its statistics web service: money
and interest rates, exchange rates, banks, securities, financial accounts,
balance of payments, public finances, prices and the real-time database of
earlier releases (BBKRT). One table per Bundesbank dataflow; each time series
is a code in the column 'series', with its title as label.

Find a series with find_tables (words from its title, German or English),
read the table with describe_table, then query it with query_sql, usually
WHERE series = '<key>'. Values are as published: value * 10^unit_mult in the
series unit. Cite the citation ids returned.

as_of uses the data as this server downloaded it on or before a date; see
list_versions and source_status. The resource bundesbank://readme describes the
source and its known problems.
"""


def _readme() -> str:
    return importlib.resources.files(bundesbank_mcp).joinpath(
        'SOURCE.md').read_text(encoding='utf-8')


def build_server(data: datadir.DataDir) -> MCPServer:
    """Returns the MCP server for a data folder."""
    stores = builds.StoreProvider(data, table_index.DuckdbTableStore)
    server = MCPServer(NAME,
                       instructions=INSTRUCTIONS,
                       version=bundesbank_mcp.__version__)
    tables.register_table_tools(server,
                                server_name=NAME,
                                stores=stores,
                                table_url=ingest.table_url)
    builds.register_status_tool(
        server, lambda: tables.table_status(data, ingest.DATAFLOWS_URL))
    tables.register_table_resources(server,
                                    server_name=NAME,
                                    stores=stores,
                                    table_url=ingest.table_url,
                                    readme=_readme)
    return server
