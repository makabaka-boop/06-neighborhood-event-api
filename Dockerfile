FROM --platform=$BUILDPLATFORM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
ARG TARGETOS TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/app .

FROM alpine:3.20
RUN adduser -D -H app && mkdir -p /data && chown app:app /data
USER app
WORKDIR /app
COPY --from=build /out/app /app/app
ENV DB_PATH=/data/events.db
EXPOSE 8111
CMD ["/app/app"]
