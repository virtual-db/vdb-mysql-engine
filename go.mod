module github.com/virtual-db/vdb-mysql-engine

go 1.27.4

require (
	github.com/go-sql-driver/mysql v1.10.2
	github.com/tidwall/btree v1.8.2
	github.com/virtual-db/vdb-core v0.1.0-alpha.6
	github.com/virtual-db/vdb-mysql-storage v0.0.0
	google.golang.org/protobuf v1.36.12
	gopkg.in/yaml.v3 v3.0.1
	vitess.io/vitess v0.24.5
)

require (
	filippo.io/edwards25519 v1.2.0 // indirect
	github.com/AnqorDX/dispatch v0.0.1-alpha-1 // indirect
	github.com/AnqorDX/pipeline v0.0.1-alpha-1 // indirect
	github.com/golang/glog v1.2.5 // indirect
	github.com/lmittmann/tint v1.2.1 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/planetscale/vtprotobuf v0.6.1-0.20250313105119-ba97887b0a25 // indirect
	github.com/spf13/pflag v1.1.0 // indirect
	github.com/virtual-db/vdb-core/types v0.0.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261118221215-c8830f628b3f // indirect
	google.golang.org/grpc v1.85.0 // indirect
)

replace github.com/virtual-db/vdb-mysql-storage => ../vdb-mysql-storage

replace github.com/virtual-db/vdb-core/types => ../vdb-core/types
