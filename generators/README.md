# Generating inputs

## Sales and string pairs

[synthetic.py](synthetic.py) is the standalone generator used for the native scaling runs. With Python 3.12 or later and DuckDB 2.0.1 installed, try a small build from the repository root.

```sh
python generators/synthetic.py --rows 10000 --threads 2 --output local/sales.duckdb --audit
```

The full series used 100 million, 400 million, 1.6 billion and 16 billion rows. A full-scale database can take hundreds of gigabytes before allowing for temporary files. Start small.

* Each size has that many **sales and string pairs**. Pass `--no-pairs` to skip
  the string workload. A pair ID is independent of the sale with the same ID.
* `--audit` issues extra scans after generation. Times in the JSON report cover
  generation through closing the file. The audit is outside this interval.
* `--batch-rows` caps each transaction at 50 million rows by default. One
  temporary table of offsets feeds parallel scans. Each batch computes new
  attributes from global row IDs. No whole-table shuffle or Python row loop
  is needed. Use `--memory-limit 32GB` or similar to set DuckDB's build budget.
* After an interruption, repeat the same command with `--resume` if the
  database and its accompanying files survived. Each committed batch updates
  `generation` atomically. The recipe includes build version, seed, domains,
  batch size and thread count. Check that `sales_rows` and `pair_rows` match
  the requested counts before using the data. Loss of the underlying volume
  requires a rebuild.
* Generate once per size. Use that exact completed file read-only for every
  version. The script requests the same v0.10.2 storage compatibility as our
  TPC-H comparison and lets DuckDB select compression. Values are deterministic
  for a fixed recipe, but parallel writers can change physical row order.
  Use `ORDER BY transaction_id` or `ORDER BY pair_id` for a reproducible preview.

## What varies

At 100m, 400m, 1.6bn and 16bn transactions, the grouping columns contain
exactly 100 categories, 1m products, 10m accounts and 100m customers.
`stores` has 10,000 rows and `customers` has 100m. Smaller examples shrink
the domains automatically. The JSON report gives the actual sizes.

A permutation assigns one guaranteed occurrence to each customer, account,
product and store. For domains of at least 100 keys, the most popular 1%,
next 9% and other 90% receive approximately 15%, 35% and 50% of **additional**
transactions. Popular IDs are scattered throughout the integer range.
At 100m transactions each customer necessarily occurs once. The window
partitioned by customer and the customer distinct count are special cases
at that scale. Accounts form an independent grouping, with no fixed mapping
to a customer.

Each product belongs to one category. Some categories are more popular, and
the amount distribution depends on category. Amounts are positive integer
cents with a long right tail and frequent .95 and .99 endings. Quantity and
optional discount are separate attributes. Dates span 2023–2025 with rising
sales, weekend and year-end peaks, and some late arrivals. Sales are grouped
roughly by date. These are modelling assumptions for studying query behaviour.

The `name_pairs` table uses a seeded pool of random ASCII letters. The intended
mix is 10% exact, 10% deletion, 10% transposition, 15% initial, 15% sharing
one token and 40% unrelated. Both columns include strings above and below
12 bytes. No person records or name list are inputs.

## Useful comparisons

The following queries return the same weighted sum for the same set of stores.
Only the join key changes. Check both elapsed times and speed-ups.

```sql
SELECT sum(amount_cents * weight) FROM sales JOIN stores USING (store_id);
SELECT sum(amount_cents * weight) FROM sales JOIN stores USING (external_store_id);
```

These filters select roughly similar shares of transactions. The second
can benefit from physical date locality. Check rows scanned in a separate
profile before attributing a difference to row-group pruning.

```sql
SELECT sum(amount_cents) FROM sales WHERE amount_cents > 15000;
SELECT sum(amount_cents) FROM sales WHERE transaction_ts >= TIMESTAMP '2025-10-01';
```

For windows, include `transaction_id` after `transaction_ts` to break ties.
For a full sort, verify the plan retains the sort and consumes the intended
columns. A small `LIMIT` can turn this into a top-N benchmark.

## TPC-H extension inputs

[tpch.py](tpch.py) creates a fresh DuckDB database using the DuckDB TPC-H extension. It requires the extension for the running version of DuckDB. To install it explicitly if needed, run `INSTALL tpch` in that version. Pass `--extension-directory` to use a local extension cache.

```sh
python generators/tpch.py --scale 0.01 --threads 2 --output local/tpch.duckdb
```

Scale 0.01 is for a small local check. The research series starts at scale 1. For historical comparisons, consult `generator_version`, `generation_threads` and `storage_compatibility` in the dataset. In particular, some DuckDB 1.5.6 tests read databases generated by 2.0.1 with `--compatibility v0.10.2`. Keep a fixed database for repeated measurements.

Continue with the [benchmark runner](../benchmarks/README.md).
