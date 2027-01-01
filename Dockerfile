FROM golang:1.23-alpine AS builder
WORKDIR /src
COPY go.mod ./
COPY cmd/ ./cmd/
COPY internal/ ./internal/
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/vectorgate ./cmd/vectorgate

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/vectorgate /vectorgate
EXPOSE 8098
ENTRYPOINT ["/vectorgate"]
