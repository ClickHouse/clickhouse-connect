# TCP replay fixtures

These files come from `tests/fixtures` in ch-core-rs v0.3.0, commit
`3dae65879f4c1f4da34ac7f386b0bf73ed714ef6`. The filenames and bytes match
upstream. The captures use ClickHouse 26.8.1.2041 with protocol revision 54460.

The `tcp_compressed_query_lz4_totals_extremes_*` files contain the request and
response for the same query as the uncompressed `tcp_query_totals_*` capture.
The upstream `tcp_compressed_query_rev54460.json` records frame sizes and
checksums. The `tcp_query_oracle_rev54460.rs` and `tcp_insert_oracle_rev54460.rs`
files record packet offsets, event order and expected values for the uncompressed
captures. [Source fixtures](https://github.com/ClickHouse/ch-core-rs/tree/v0.3.0/tests/fixtures)
