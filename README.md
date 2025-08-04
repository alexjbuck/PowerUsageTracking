# power usage tracking

This is my personal database for storing my power usage as reported by Dominion Energy

## Extract

I download excel spreadsheet files and place them into "1.unprocessed". Once they're ingested they get moved into "2.archived"

The excel spreadsheets have 2 tabs, "kWH Usage Data" and "kW Usage Data". Each tab has the same structure:

2 columns of account information, 1 date column and then 48 columns of times (half hour increments for 24 hours).

- Account No (u32)
- Recorder ID (u32)
- Date (MM/DD/YYYY)
- 12:00 AM kW (or kWH on the kWH tab) (f32 value)
- 12:30 AM kW ...
- etc...
- 11:30 PM kW ...

The "values" of the time columns are the kW or kWH usage. Given that they come in 30 minute increments, the kWH for any period is just 1/2 hour times the kW value for that period, so its just 1/2 the value. We will never use the kWH usage table and just record the kW usage in 30 minute increments instead. We can re-compute the kWH usage from this data easily.

### Transform

We need to perform a "melt" operation to take the wide data and turn it into the following schema:

- Account No (u32)
- Recorder ID (u32)
- Datetime (timestamptz)
- Power kW (f32)
- Datetime modified (timestamptz) (set as now())

### Load

Once the data from the new spreadsheet is transformed into this 4 column structure, it should be merged into the "database" which is stored as a parquet file and manipulated by duckdb.

### Deduplication

If there are rows with the same Datetime, Power kW, Recorder ID, and Account No then the version with the latest "datetime modified" should be dropped and those rows deduplicated.


