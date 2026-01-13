FROM golang:alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
ENV GOTOOLCHAIN=local
RUN go mod download

# Copy source code
COPY . .

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
    -a -installsuffix cgo \
    -ldflags '-w -s' \
    -o pulsestream ./cmd/pulsestream

FROM alpine:latest

RUN apk --no-cache add ca-certificates tzdata wget

WORKDIR /root/

COPY --from=builder /app/pulsestream .

EXPOSE 8080 50051 9090

RUN addgroup -g 1000 pulsestream && \
    adduser -D -u 1000 -G pulsestream pulsestream && \
    chown -R pulsestream:pulsestream /root

USER pulsestream

CMD ["./pulsestream"]