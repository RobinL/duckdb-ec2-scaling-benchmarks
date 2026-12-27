# Windows, Linux, Parquet imports and S3

These seven DuckDB 2.0.1 runs add 2,662 query calls. The [worked SQL](../examples/reports.sql) reproduces the comparisons from the Parquet file.

## Windows and Linux

For each scale factor we used the same TPC-H database file on Amazon Linux 2023 and Windows Server 2025. SF10 used 16 threads on an m8a.4xlarge and SF100 used 64 on an m8a.16xlarge. Each CLI pass ran the 22 queries in order, reversing the order on the second pass. Each query had one warm-up and three timed calls per pass. Python used one pass. We took the median for each query and summed the 22 medians.

| Scale | CLI Linux | CLI Windows | Python Linux | Python Windows |
|---|---:|---:|---:|---:|
| SF10 | 0.96 s | 1.38 s | 0.96 s | 2.36 s |
| SF100 | 3.42 s | 8.30 s | 3.46 s | 71.94 s |

In `os_probe`, select `threads = vcpus` and mode `cli`, or use `default` at SF10 and `suite` at SF100 for Python. The 1,200 calls include additional thread, allocator and process tests. Keep those modes separate. The `generated` test rebuilt its own input. CLI hashes cover formatted output and Python hashes cover the warm-up result. Compare hashes within an interface. The OS probes lack stage timestamps and CLI CPU times.

## Parquet imports

The storage experiments used 64 threads on an m8a.16xlarge with 1.6 billion sales and 100 million customers. The four-query report filters by date, totals sales, groups by category and joins to customers, in that order.

* `parquet_reports` contains 600 calls. Each strategy started with a request to evict the ZSTD input files from the OS cache. We ran 50 reports in one session per strategy. We queried Parquet directly, imported four sales columns or imported all eleven. Both imports included customers. For warm query medians, use iterations 2–50. For break-even comparisons, use `extra_metrics.report_seconds`, the elapsed time through that report including setup and import. The four calls share this value. The selected import first overtook direct queries at report 22.
* `parquet_import` contains 510 calls across ZSTD and Snappy. Each strategy ran five rounds per build, with one initial build and two warm repeats. The category-only strategy ran two queries. The other strategies ran five, including grouping by customer. Compare the same query and pass across strategies.

## S3

In `s3_reports` we ran two passes for each layout and access method in a fresh session per trial. The layouts were a native database, one Parquet file per table, 64 sales files or monthly partitions. The monthly date filter also used the partition key. We queried S3 directly or downloaded the files to EBS first. Both were in the same AWS region.

Each stage has 20 calls across five reports, then two extra customer aggregations. Filter on `extra_metrics.in_report` to keep the 320 report calls. Use the mean across passes of the cumulative clock at calls 1, 4 and 20. The clock includes setup and any download. Network counters measure host traffic and can include unrelated activity.

## Reading the storage rows

A stage is a whole session. `sample_number` counts calls in order. `extra_metrics` contains the iteration, setup time in seconds and, for S3, cumulative seconds (`cumulative`), download seconds and network bytes received (`rx` per call and `setup_rx` including download). Extra customer calls have their own iteration counter. Use `wall_time_ms` for the individual SQL call. The generation SQL reconstructs the source tables. The physical files and views require the recorded layout and setup. Diagnostics were collected after timing, on the second build for the codec study, the only build for the 50 reports and the first pass for S3.
