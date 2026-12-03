# Deutsche Bundesbank: time series

## What it is

All time series the Deutsche Bundesbank publishes through its statistics web
service (SDMX 2.1, `https://api.statistiken.bundesbank.de/rest/`): about 90
dataflows covering money and interest rates, exchange rates, banking and
securities statistics, financial accounts, external sector, public finances,
prices, the economy, and the real-time database (BBKRT) with earlier releases
of key series. Titles, labels and comments come in German and English.

## How this server shows it

- One table per dataflow (`BBEX3`, `BBK01` ...). The column `series` holds the
  full Bundesbank series key, such as `BBEX3.D.USD.EUR.BB.AC.000`; its label is
  the series title, so `find_tables` finds a series by words from its title.
- Then one column per dimension in key order, named like the Bundesbank's
  dimension id in lower case (`bbk_std_freq`, `bbk_std_currency` ...), then
  `time`, `value`, `flag` (the observation status, `OBS_STATUS`), `unit` and
  `unit_mult`.
- `value` is as published. The amount is `value * 10^unit_mult` in `unit`:
  a unit `EUR` with `unit_mult` 6 means millions of euros.
- `time` is the period as published: `2026`, `2026-Q3`, `2026-11` or
  `2026-11-30`. Within one frequency it sorts correctly as text.
- Rows without a value and without a status are left out.
- The real-time database (`BBKRT`) keeps every published vintage: its
  dimensions include the release date (`bbk_rtd_rel_year`, `_month`, `_day`),
  so earlier estimates can be compared with later revisions.

## Downloads and updates

- `dataflows.xml`: the list of dataflows. `structures/<id>.xml`: dimensions,
  concepts and codelists. `latest/<flow>.xml`: every series with its attributes
  and newest observation. `data/<flow>.csv`: all observations.
- The service sends no ETag or Last-Modified and ignores `updatedAfter`. Each
  run fetches the small `latest` files; a flow whose `latest` file is unchanged
  is taken over from the previous snapshot, but at most for 7 days, after which
  it is downloaded in full again. A revision of an old value without a new
  observation can therefore take up to a week to arrive.
- robots.txt: `api.statistiken.bundesbank.de` has none (HTTP 404 on
  2026-12-03), which RFC 9309 treats as allowing everything.

## Known problems

- Without a series key, the service ignores `detail` and `lastNObservations`
  and returns every attribute on every row: the exchange rate flow alone was
  2.3 GB. The server always sends a key of wildcards.
- Dataflow names are cut at about 100 characters by the source.
- Series titles and comments are the Bundesbank's; breaks in series are
  described there and in the `flag` codes, not marked otherwise.

## Licence

Not reviewed. The Bundesbank's terms of use for its statistics have not been
checked: use for internal evaluation only until they are.
