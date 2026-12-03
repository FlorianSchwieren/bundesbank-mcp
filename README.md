# bundesbank-mcp

Unofficial MCP server for the time series of the Deutsche Bundesbank, from its
SDMX web service. One table per dataflow, searchable by series titles in German
and English, queryable with SQL, with dated snapshots and citations.

The source and its known problems are in
`src/bundesbank_mcp/SOURCE.md`.

```bash
pip install .                                    # Python 3.10 or newer
```

```bash
bundesbank-mcp --data-dir data/bundesbank update   # download and build
bundesbank-mcp --data-dir data/bundesbank serve    # MCP over stdio
```

Tools: `find_tables`, `describe_table`, `list_codes`, `query_sql`,
`list_versions`, `source_status`. Resources: `bundesbank://readme`,
`bundesbank://tables`, `table://bundesbank/<flow>`.
