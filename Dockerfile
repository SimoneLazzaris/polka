FROM golang:1.27 AS builder
ARG COMMIT=
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
# .git is needed to derive the commit; .dockerignore keeps it in the context.
COPY . .
ENV CGO_ENABLED=0
RUN if [ -z "${COMMIT}" ]; then \
        git config --global --add safe.directory /src; \
        COMMIT=$(git rev-parse --short=8 HEAD 2>/dev/null || echo unknown); \
    fi; \
    go build -buildvcs=false -ldflags "-X main.commit=${COMMIT}"

FROM gcr.io/distroless/static-debian13
COPY --from=builder /src/polka /usr/local/bin/polka
EXPOSE 9093
ENTRYPOINT ["/usr/local/bin/polka"]
