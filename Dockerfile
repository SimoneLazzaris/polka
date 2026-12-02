FROM golang:1.24 AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
ENV CGO_ENABLED=0
RUN go build

FROM gcr.io/distroless/static-debian12
COPY --from=builder /src/polka /usr/local/bin/polka
EXPOSE 9093
ENTRYPOINT ["/usr/local/bin/polka"]
