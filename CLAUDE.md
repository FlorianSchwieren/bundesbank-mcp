# bundesbank-mcp

MCP server for the Bundesbank's time series. The source, its quirks and known problems are in `src/bundesbank_mcp/SOURCE.md`.

- `ingest.py` downloads the dataflow list, structures, a small `latest` file per flow and the flow's data as SDMX-CSV; `process.py` builds one table per flow with `_core.table_index`; `server.py` wires up the shared table tools.
- Always send a series key of wildcards: without one the service ignores `detail` and `lastNObservations` and sends gigabytes.
- `src/bundesbank_mcp/_core/` is the server's base: polite downloads, dated snapshots, `as_of` builds, citations, the tool interface and its conformance checks; `tests/core/` tests it. Keep it general: nothing source-specific goes there.
- Raise `PROCESSOR_VERSION` in `process.py` when processed output changes.
- Tests: `pytest`. Format: `yapf -i -r src tests`.

## Rules

- Respect robots.txt (RFC 9309). A block is never worked around: not with other user agents, mirrors or headless browsers; bot challenges count as a block. Ask the operator for an approved route instead.
- At most one request per second per host, more if Crawl-delay asks; retries honour Retry-After.
- The User-Agent is `bundesbank-mcp/<version>`. Never put personal data into requests.
- Every step has its own command: `ingest` downloads into `raw/<date>/`, `process` builds `processed/<date>/` and is repeatable, `serve` is read-only; `update` runs both and switches `CURRENT` only if everything succeeded.
- Untrusted input: XML with `defusedxml`, HTML with lxml's HTML parser (`no_network=True`), output paths through `Snapshot.get_output_path`, links validated before download.
- Tests use no network: fakes for HTTP sessions, small synthetic fixtures in `tests/testdata/`.
- Python 3.10 or newer, Google Python style, formatted with `yapf`. Docs in plain, short English; German for terms the source uses.
- Commits carry no AI attribution lines.
