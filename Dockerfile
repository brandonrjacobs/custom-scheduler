FROM golang:1.25-alpine AS builder

WORKDIR /app

COPY . .

RUN go mod download

RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o group-scheduler ./cmd/scheduler.go

FROM alpine:3.20

WORKDIR /root/
COPY --from=builder /app/group-scheduler .

CMD ["./group-scheduler"]

