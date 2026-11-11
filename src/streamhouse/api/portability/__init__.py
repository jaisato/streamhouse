"""A holder's access to their data (EU Data Act Art. 4, GDPR Art. 20).

Which records are a holder's and with which columns (:mod:`.records`), and the JSON Schema of each
record type as the API exports it (:mod:`.schema`); where they are read from (:mod:`.sources`),
the keyset pages of one holder (:mod:`.query`) with their signed cursor (:mod:`.cursor`), the
semaphore that bounds the DuckDB queries in flight (:mod:`.duckpool`), a page as JSON, NDJSON, CSV
or Parquet, whichever the request accepts (:mod:`.formats`), and the one spelling of a time that
the cursor and the formats share (:mod:`.utc`).
"""
