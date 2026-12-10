FROM golang:1.25-alpine AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -o /out/coordinator ./cmd/coordinator && \
    CGO_ENABLED=0 go build -o /out/worker ./cmd/worker && \
    CGO_ENABLED=0 go build -o /out/agentctl ./cmd/agentctl && \
    CGO_ENABLED=0 go build -o /out/notifier ./cmd/notifier && \
    CGO_ENABLED=0 go build -o /out/mcp-tickets ./cmd/mcp-tickets

FROM alpine:3.21

RUN apk add --no-cache ca-certificates && \
    addgroup -S -g 10001 dae && adduser -S -D -H -u 10001 -G dae dae

COPY --from=build /out/coordinator /app/coordinator
COPY --from=build /out/worker /app/worker
COPY --from=build /out/agentctl /app/agentctl
COPY --from=build /out/notifier /app/notifier
COPY --from=build /out/mcp-tickets /app/mcp-tickets

USER dae
