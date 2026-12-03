"""Command line: bundesbank-mcp update | serve | status | ingest | process."""

import sys

from bundesbank_mcp._core import cli

import bundesbank_mcp
from bundesbank_mcp import ingest
from bundesbank_mcp import process
from bundesbank_mcp import server

SOURCE = cli.Source(name=server.NAME,
                    version=bundesbank_mcp.__version__,
                    processor_version=process.PROCESSOR_VERSION,
                    ingest=ingest.ingest,
                    process=process.process,
                    build_server=server.build_server)


def main() -> None:
    sys.exit(cli.main(SOURCE))


if __name__ == '__main__':
    main()
