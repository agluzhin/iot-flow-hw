FROM golang:1.25.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /flow .
FROM scratch
COPY --from=build /flow /flow
USER 65532:65532
ENTRYPOINT ["/flow"]
