module github.com/luminyra/tide/integration

go 1.27

replace github.com/luminyra/tide => ../

require (
	github.com/jackc/pgx/v5 v5.13.0
	github.com/luminyra/cask v0.5.0
	github.com/luminyra/dove v0.5.0
	github.com/luminyra/dove/outbox v0.4.0
	github.com/luminyra/tide v0.0.0-00010101000000-000000000000
	modernc.org/sqlite v1.64.0
)

require (
	github.com/dustin/go-humanize v1.1.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.3 // indirect
	github.com/luminyra/codec v0.5.0 // indirect
	github.com/luminyra/coll v0.1.2 // indirect
	github.com/luminyra/conc v0.4.0 // indirect
	github.com/luminyra/errs v0.2.0 // indirect
	github.com/luminyra/fp v0.3.0 // indirect
	github.com/luminyra/memo v0.7.0 // indirect
	github.com/luminyra/resil v0.6.1 // indirect
	github.com/luminyra/rx v0.3.0 // indirect
	github.com/luminyra/tick v0.3.0 // indirect
	github.com/luminyra/veto v0.3.1 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/ncruces/go-strftime v1.1.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	github.com/stretchr/testify v1.12.1 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	modernc.org/libc v1.80.1 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.12.1 // indirect
)
