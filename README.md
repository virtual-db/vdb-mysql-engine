# vdb-mysql-engine

What is MySQL's in VDB's storage. It builds `vdb-mysql-storage` with MySQL's answers (session settings, `EXPLAIN`,
foreign-key error words, proven collations, pushdown conditions, DDL and lookups) and offers storage to its product,
`vdb-mysql`, through one type. It imports only `vdb-mysql-storage`; the product imports `vdb-core`.

## Requirements

- Go 1.27.4 (the version every VDB module uses)
- Module: `github.com/virtual-db/vdb-mysql-engine`, public

## Use

```go
eng, err := engine.New(engine.Settings{Source: source, Release: release}, api) // api is a host.DriverAPI
err = eng.Connect(ctx)
eng.Serve(conn, connID) // one row connection from vdb.so
```

Managing `mysqld`, accounts and the schema is in `vdb-mysql`; logins and the plug-in socket are in `vdb-mysql-daemon`.

## Docs

| Doc | Covers |
|---|---|
| [how-it-works.md](docs/how-it-works.md) | Start, reads, writes, logins, Source changes, restarts |
| [configuration.md](docs/configuration.md) | Every `VDB_*` setting |
| [tls.md](docs/tls.md) | TLS to the Source and from clients |
| [vdb-schema.md](docs/vdb-schema.md) | The `vdb` schema and status variables |
| [pipelines-and-events.md](docs/pipelines-and-events.md) | When `vdb-core`'s pipelines and events run in VDB for MySQL |
| [plugins.md](docs/plugins.md) | VDB plugins |
| [known-limitations.md](docs/known-limitations.md) | What behaves differently from MySQL, and why |

## Development

`make test` runs `go test -race ./...`. CI checks that only `vdb-mysql-storage` is imported.

## License

Elastic License 2.0 (ELv2). See [LICENSE.md](LICENSE.md).
