FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY go.sum* ./
RUN go mod download || true
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/watcher .

FROM gcr.io/distroless/static:nonroot
COPY --from=build /out/watcher /watcher
USER nonroot:nonroot
ENTRYPOINT ["/watcher"]
