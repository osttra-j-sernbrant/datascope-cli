# datascope-cli

A command-line interface for the Refinitiv DataScope Select API.

## Installation

```bash
go build ./cmd/datascope-cli
```

## Configuration

The CLI requires your DataScope credentials to be set as environment variables:

```bash
export DATASCOPE_USERNAME="your_username"
export DATASCOPE_PASSWORD="your_password"
```

Alternatively, you can provide them in an environment file using the `--env-file` flag:

```bash
./datascope-cli --env-file .env extract eod AAPL.O
```

## Usage

### Global Flags

- `--csv`: Output results in CSV format (default is JSON).
- `--debug`: Enable debug logging (prints raw API requests/responses).
- `--env-file`: Path to .env file to load environment variables from.
- `-v`, `--verbose`: Enable verbose mode (prints API notes/warnings).

### Commands

#### `search`
Search for an instrument by identifier.

```bash
./datascope-cli search AAPL.O
./datascope-cli search isin:US0378331005
```

#### `extract`
Perform various types of data extractions.

##### `endofday` (alias: `eod`)
```bash
./datascope-cli extract eod AAPL.O MSFT.O
./datascope-cli extract eod --fields ALL @identifiers.txt
```

##### `composite` (alias: `comp`)
```bash
./datascope-cli extract comp AAPL.O
```

##### `pricehistory` (alias: `ph`)
```bash
# Last 20 days (default)
./datascope-cli extract ph AAPL.O

# Specific date range
./datascope-cli extract ph --start-date 2024-01-01 --end-date 2024-01-31 AAPL.O

# Single specific date
./datascope-cli extract ph --date 2024-02-15 AAPL.O
```

##### `intraday`
```bash
./datascope-cli extract intraday AAPL.O
```

##### `corporateactions` (alias: `ca`)
```bash
./datascope-cli extract ca AAPL.O
```

##### `termsandconditions` (alias: `tc`)
```bash
./datascope-cli extract tc AAPL.O
```

### Identifier Format

Identifiers can be provided in the format `Type:ID:Source`. If `Type` is omitted, `Ric` is assumed.

Supported types: `ric`, `chain`, `isin`, `cusip`.

Example: `isin:US0378331005`

### Batch Input

You can read a list of identifiers from a file by prefixing the filename with `@`:

```bash
./datascope-cli extract eod @my_instruments.txt
```

The file should contain one identifier per line. Lines starting with `#` are ignored.

### Custom Fields

For commands that support the `--fields` flag (`eod`, `comp`, `ph`, `intraday`, `tc`), you can specify:
- `DEFAULT`: Use the default field set.
- `ALL`: Use all available fields for that extraction type.
- A comma-separated list: `RIC,Price,Currency`.
- A file containing fields: `@my_fields.txt`.
- Append to defaults: `+MyExtraField,AnotherField`.
