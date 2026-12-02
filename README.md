# polka
Simple but effetctive policy daemon for postfix.

This simple daemon counts the number of messages sent by authenticated users OR by IP (if the SMTP AUTH is not used),
storing the information in a simple mysql table.

By default, a new entry is created with a default limit (read by configuration), but that value can be overriden
by the sysadmin simply updating the table.

In addition, the daemon refuses messages from/to blacklisted sender/recipient, also stored in mysql tables.

Used in production and very stable and effective.

## Build

The commit hash printed at startup is injected at build time:

```sh
go build -ldflags "-X main.commit=$(git rev-parse --short=8 HEAD)"
```

A plain `go build` falls back to the VCS revision recorded by the Go toolchain.
For Docker, pass it as a build argument:

```sh
docker build --build-arg COMMIT=$(git rev-parse --short=8 HEAD) .
```
