FROM docker.m.daocloud.io/library/golang:1.22-alpine AS builder

ENV GOPROXY=https://goproxy.cn,direct

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY *.go ./
COPY internal ./internal
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/lora-rtu-bridge .

FROM scratch
USER 65532:65532
WORKDIR /app
COPY --from=builder /out/lora-rtu-bridge /app/lora-rtu-bridge
ENTRYPOINT ["/app/lora-rtu-bridge"]
