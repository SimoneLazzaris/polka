FROM golang:1.27 AS builder
ARG COMMIT=unknown
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
ENV CGO_ENABLED=0
RUN go build -ldflags "-X main.commit=${COMMIT}"

FROM gcr.io/distroless/static-debian13
COPY --from=builder /src/polka /usr/local/bin/polka
EXPOSE 9093
ENTRYPOINT ["/usr/local/bin/polka"]
