FROM golang:1.24-alpine AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/consumer ./cmd/consumer

FROM gcr.io/distroless/static-debian12
WORKDIR /app

COPY --from=build /out/consumer /app/consumer

ENTRYPOINT ["/app/consumer"]
