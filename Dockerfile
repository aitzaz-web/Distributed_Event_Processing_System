# Build stage
FROM golang:1.21-alpine AS builder

WORKDIR /app

# Copy go mod files
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build API
RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o /app/bin/api ./cmd/api

# Build Worker
RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o /app/bin/worker ./cmd/worker

# Runtime stage
FROM alpine:latest

RUN apk --no-cache add ca-certificates tzdata

WORKDIR /root/

# Copy binaries from builder
COPY --from=builder /app/bin/api .
COPY --from=builder /app/bin/worker .

EXPOSE 8080

# Default to API, can be overridden
CMD ["./api"]
