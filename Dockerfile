# Build: a static binary, no cgo.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /mq ./cmd/mq

# Run: small image with a shell (handy for poking at /data during demos).
FROM alpine:3.21
COPY --from=build /mq /usr/local/bin/mq
VOLUME /data
EXPOSE 9092
ENTRYPOINT ["mq"]
CMD ["serve", "--addr", ":9092", "--dir", "/data"]
