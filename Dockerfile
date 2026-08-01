FROM golang:1.26-alpine AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/eventlab ./cmd/eventlab

FROM alpine:3.23
RUN addgroup -S eventlab && adduser -S -G eventlab eventlab
COPY --from=build /out/eventlab /usr/local/bin/eventlab
USER eventlab
ENTRYPOINT ["/usr/local/bin/eventlab"]

