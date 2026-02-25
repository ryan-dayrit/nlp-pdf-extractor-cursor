FROM golang:1.24-alpine AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/grpc-service ./cmd/server

FROM gcr.io/distroless/static-debian12
WORKDIR /app

COPY --from=build /out/grpc-service /app/grpc-service

EXPOSE 50051 8080
ENV DOCUMENT_STORAGE_DIR=/data/documents
VOLUME ["/data/documents"]

ENTRYPOINT ["/app/grpc-service"]
