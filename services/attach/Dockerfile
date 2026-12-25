FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN --mount=type=cache,target=/root/.cache/go-build go test ./... && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /attach .

FROM scratch
COPY --from=build /attach /attach
USER 10001:10001
ENTRYPOINT ["/attach"]
