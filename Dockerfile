FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /nfs-s3 ./cmd/nfs-s3

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
COPY --from=build /nfs-s3 /usr/local/bin/nfs-s3
EXPOSE 2049
USER nobody
ENTRYPOINT ["nfs-s3"]
