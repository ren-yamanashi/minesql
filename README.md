<p align="center">
  <img width="160px" height="160px" src="./packages/spec-viz/public/favicon.svg" alt="MineSQL logo">
</p>

<h1 align="center">MineSQL</h1>
<p align="center">MineSQL is a simple RDB inspired by MySQL.</p>

## Documentation

See [MineSQL Spec](https://ren-yamanashi.github.io/minesql/) for more details. (Now only japanese)

This site is the map of that specification. It lets readers go from the whole down to the details without getting lost.

## Usage

### Start Server

```sh
make build
./bin/server -h <host> -p <port> --init-user <username> --init-host <allowed-host>
```

| Argument      | Description                                                       |
| ------------- | ----------------------------------------------------------------- |
| `-h`          | Hostname or IP address                                            |
| `-p`          | Port number                                                       |
| `--init-user` | Initial username (first startup only)                             |
| `--init-host` | Allowed host pattern: `%` for all hosts, `192.168.1.%` for subnet |

A random password is generated and printed to the server log. On subsequent startups, `--init-user` and `--init-host` are not needed.

### Connect

MineSQL implements the MySQL protocol, so you can connect using the MySQL client. Connection always uses TLS.

```sh
mysql -u <username> -p<password> -h <host> -P <port> --default-auth=caching_sha2_password --ssl-mode=REQUIRED
```

To change the password:

```sql
ALTER USER '<username>'@'<host>' IDENTIFIED BY '<new-password>';
```

## Settings

| Environment Variable          | Description                                        | Default Value   |
| ----------------------------- | -------------------------------------------------- | --------------- |
| `MINESQL_DATA_DIR`            | Data file storage directory                        | `./data`        |
| `MINESQL_BUFFER_SIZE`         | Buffer pool size (number of pages)                 | `100`           |
| `MINESQL_REDO_LOG_MAX_SIZE`   | Max redo log size (bytes) for page cleaner trigger | `1048576` (1MB) |
| `MINESQL_MAX_DIRTY_PAGES_PCT` | Max dirty page percentage for page cleaner trigger | `90`            |

## Feature

| Statement    | Implementation |
| ------------ | -------------- |
| CREATE TABLE | ✅             |
| SELECT       | ✅             |
| INSERT       | ✅             |
| DELETE       | ✅             |
| UPDATE       | ✅             |
| Transaction  | ✅             |
| ALTER USER   | ✅             |
| Account      | ✅             |
