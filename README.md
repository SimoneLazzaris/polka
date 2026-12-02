# polka
Simple but effetctive policy daemon for postfix.

This simple daemon counts the number of messages sent by authenticated users OR by IP (if the SMTP AUTH is not used),
storing the information in a simple mysql table.

By default, a new entry is created with a default limit (read by configuration), but that value can be overriden
by the sysadmin simply updating the table.

In addition, the daemon refuses messages from/to blacklisted sender/recipient, also stored in mysql tables.

Used in production and very stable and effective.

## Build

Just build it:

```sh
go build
```

Inside a git checkout the Go toolchain records `vcs.revision` in the binary and
polka prints its first 8 characters at startup. Where that metadata is missing
(release tarball, container build context without `.git`), inject it explicitly:

```sh
go build -ldflags "-X main.commit=$(git rev-parse --short=8 HEAD)"
```

For Docker, just run:

```sh
docker build .
```

The Dockerfile reads the commit from `.git` in the build context. If the context
has no `.git` (for example an exported source tree), pass it explicitly:

```sh
docker build --build-arg COMMIT=$(git rev-parse --short=8 HEAD) .
```
