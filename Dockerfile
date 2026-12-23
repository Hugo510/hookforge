FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /hookforge ./cmd/hookforge

FROM alpine:3.23
RUN apk add --no-cache ca-certificates && adduser -D -H -u 10001 hookforge
COPY --from=build /hookforge /usr/local/bin/hookforge
USER 10001
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/hookforge"]
