# Configuration

Settings come from environment variables, then `/etc/vdb/vdb.yaml` (`VDB_CONFIG_FILE`; keys are the names below in
lower case without `VDB_`), then defaults. An invalid value stops start-up with a message naming the variable.

| Variable | Default | Meaning |
|---|---|---|
| `VDB_SOURCE_HOST`, `VDB_SOURCE_PORT` | required, 3306 | The Source |
| `VDB_SOURCE_USER`, `VDB_SOURCE_PASSWORD` or `VDB_SOURCE_PASSWORD_FILE` | required | The service account |
| `VDB_SOURCE_DATABASES` | every visible database | Comma-separated databases to expose |
| `VDB_SOURCE_SSL_CA` | empty | PEM file of the CA to check the Source certificate against; empty checks nothing (`tls.md`) |
| `VDB_ENV_ID` | host name | Tags every Source statement's comment |
| `VDB_ENV_CLASS` | `small` | `small`, `medium` or `large`: `mysqld` buffers and connection limits |
| `VDB_LISTEN_PORT` | 3306 | The client port |
| `VDB_CLIENT_TLS_CERT_FILE`, `VDB_CLIENT_TLS_KEY_FILE` | empty | Client TLS certificate; otherwise `mysqld` generates one |
| `VDB_MEMORY_RESERVE` | 0.10 | Fraction of memory kept free; writes past it fail with 1114 |
| `VDB_DELTA_MAX_BYTES` | 0 | A fixed cap on the Delta's size (0: none) |
| `VDB_AUTO_INCREMENT_GAP` | 1000000 | Gap above the Source's AUTO_INCREMENT for new rows of mirrored tables |
| `VDB_BATCH_ROWS`, `VDB_BATCH_BYTES` | 4096, 524288 | Rows and bytes per batch and per Source page (a page shrinks to about `VDB_BATCH_BYTES` from the table's average row size; a scan with a pushed condition reads at most `VDB_BATCH_ROWS` index entries per request) |
| `VDB_SOURCE_READ_AHEAD` | on | A Source cursor sends its next request while the rows of its last one are being used, from its second batch on, so the Source and VDB work at the same time. Same requests, same snapshot; `off` restores strictly one request at a time |
| `VDB_INSERT_BATCH`, `VDB_LOOKUP_BATCH` | 1000, 1000 | Rows per bulk insert batch; keys per Source lookup request (each key's rows are paged, about `VDB_BATCH_ROWS` rows per request) |
| `VDB_WRITE_BATCH` | 1000 | Rows of one `UPDATE` or `DELETE` that vdb.so sends per request (0: one row per request). Off for `UPDATE IGNORE`/`DELETE IGNORE`, statements that call stored routines, tables with triggers for that statement, and tables that a foreign key references with `CASCADE`, `SET NULL` or `SET DEFAULT`; rows are applied in order and stop at the first error, as one at a time |
| `VDB_SOURCE_MAX_CONNECTIONS` | from the class | Snapshot connections to the Source |
| `VDB_SOURCE_CONNECT_WAIT` | 5s | Wait for a Source connection |
| `VDB_SOURCE_REQUEST_TIMEOUT` | 30s | `max_execution_time` of every Source statement |
| `VDB_MAX_SOURCE_ROWS` | 0 | Rows one statement may read from the Source (0: no limit) |
| `VDB_SOURCE_RETRY_WINDOW` | 10s | Retries before a snapshot opens |
| `VDB_SOURCE_SNAPSHOT` | `on` | `off` reads without a consistent snapshot |
| `VDB_SOURCE_SNAPSHOT_IDLE_TIMEOUT`, `VDB_SOURCE_SNAPSHOT_MAX_AGE` | 60s, 15m | Snapshot limits: idle time between requests, and age, checked at each statement's first Source request (a statement still reading keeps its snapshot) |
| `VDB_SOURCE_SNAPSHOT_POLICY` | `strict` | `relaxed` renews an expired snapshot with a warning |
| `VDB_SOURCE_BUSY_THREADS` | 64 | Background reads pause above this many running Source threads |
| `VDB_COUNT_MAX_SHADOWED` | 100000 | Above this many changed keys, `COUNT(*)` counts rows instead |
| `VDB_PUSHDOWN` | `on` | Push conditions to the Source |
| `VDB_SCHEMA_POLL`, `VDB_GRANT_POLL` | 60s, 30s | Polling intervals |
| `VDB_SOURCE_LOG_SIZE`, `VDB_SOURCE_LOG_FILE` | 10000, empty | The Source request log: the last records kept for `vdb.source_requests` (about 140 bytes each plus their text, allocated as they arrive), and an optional JSON-lines file |
| `VDB_LOG_FORMAT` | `json` | `json` or `text` |
| `VDB_LOG_LEVEL` | `info` | `debug` adds debug-level logs (pushdown decisions, Source requests); environment only |
| `VDB_COLLATIONS_UNDER_TEST` | empty | **Testing only.** Comma-separated collations treated as proven. Read the warning below before setting it |
| `VDB_PLUGIN_DIR` | `/var/lib/vdb/plugins` | VDB plugins (none ship in v1) |
| `VDB_MYSQLD_STOP_TIMEOUT`, `VDB_MYSQLD_RESTART_WINDOW` | 30s, 5m | `mysqld` shutdown; three crashes in the window stop the container |
| `VDB_MYSQLD_SORT_BUFFER_SIZE`, `VDB_MYSQLD_JOIN_BUFFER_SIZE`, `VDB_MYSQLD_TMP_TABLE_SIZE`, `VDB_MYSQLD_TEMPTABLE_MAX_RAM`, `VDB_MYSQLD_INNODB_BUFFER_POOL_SIZE`, `VDB_MYSQLD_MAX_CONNECTIONS` | from the class | Override one class value of VDB's `mysqld` (see [Tuning VDB's mysqld](#tuning-vdbs-mysqld)) |
| `VDB_MYSQLD_CONF_DIR` | `/etc/vdb/mysqld.conf.d` | Option files (`*.cnf`) for any other `mysqld` option; ignored when the directory does not exist |

## Tuning VDB's mysqld

VDB runs its own `mysqld`. You can tune it the way you would tune any MySQL
server. It is not used like a stock server, though: it builds its temporary
tables, sorts and joins from Source rows. So VDB's defaults differ from
MySQL's.

**Class values.** `VDB_ENV_CLASS` picks the starting values. Each one can be
overridden with its own variable:

| Option (variable) | `small` | `medium` | `large` | MySQL default |
|---|---|---|---|---|
| `sort_buffer_size` (`VDB_MYSQLD_SORT_BUFFER_SIZE`) | 256K | 1M | 2M | 256K |
| `join_buffer_size` (`VDB_MYSQLD_JOIN_BUFFER_SIZE`) | 256K | 1M | 2M | 256K |
| `tmp_table_size` (`VDB_MYSQLD_TMP_TABLE_SIZE`) | 256M | 512M | 1G | 16M |
| `temptable_max_ram` (`VDB_MYSQLD_TEMPTABLE_MAX_RAM`) | 1G | 2G | 4G | 3% of RAM, at least 1G |
| `innodb_buffer_pool_size` (`VDB_MYSQLD_INNODB_BUFFER_POOL_SIZE`) | 256M | 512M | 1G | 128M |
| `max_connections` (`VDB_MYSQLD_MAX_CONNECTIONS`) | 50 | 150 | 500 | 151 |

`tmp_table_size` and `temptable_max_ram` are caps. Memory is used only while a
statement needs a temporary table. A temporary table that outgrows them goes to
disk in InnoDB and is read back through `innodb_buffer_pool_size`. A semijoin
weedout over 2M Source rows took 33.6 s with 16M temp tables and a 32M pool,
and 8.4 s with the `small` values above.

**Any other option.** Put option files in `VDB_MYSQLD_CONF_DIR`, for example by
mounting a directory at `/etc/vdb/mysqld.conf.d`. Each file must end in `.cnf`,
start with `[mysqld]`, and be readable by the `vdb` user:

```ini
[mysqld]
tmp_table_size = 1G
innodb_buffer_pool_size = 512M
```

VDB writes `my.cnf` at every `mysqld` start in three parts. Later values win:
1. The class values and `VDB_MYSQLD_*` variables above.
2. The files in `VDB_MYSQLD_CONF_DIR`, which override part 1.
3. The settings VDB needs to work, which override the files: data directory,
   sockets, ports, plug-ins, `default_storage_engine`,
   `default_tmp_storage_engine`, `tmpdir`, `secure_file_priv`, binary log off,
   event scheduler off, `local_infile`, `skip_name_resolve`, `partial_revokes`,
   and the client certificate.

A file with an option `mysqld` does not know stops `mysqld` from starting. VDB
logs the error.

## Warning: `VDB_COLLATIONS_UNDER_TEST`

This setting exists for one job: the collation proof suite in vdb-tests
(`runner collations`), which has to see VDB's own order and equality for a
collation before that collation is proven. Do not set it anywhere else.

For each collation it names, VDB trusts its sort images for that collation:
- it reads indexes in image order, so mysqld skips its own sort;
- it decides `=` and uniqueness by image equality, in unique checks, foreign
  keys and lookups.

If the images of a collation do not match MySQL's rules for that release,
then with this setting on:
- `ORDER BY` and range reads on its indexes can return rows in the wrong
  order or miss rows;
- a `UNIQUE` key can reject a value that is not a duplicate, or accept one
  that is;
- a foreign key can find a parent row that does not exist, or miss one that
  does.

None of these produce an error. The results are simply wrong.

Without the setting, VDB uses only the collations proven for the release in
`internal/collations/proven.yaml`, and lets mysqld sort and compare all
others. VDB logs a warning at start-up whenever the setting is on. To prove a
collation for real, run the suite and add its results to `proven.yaml` by
pull request.
