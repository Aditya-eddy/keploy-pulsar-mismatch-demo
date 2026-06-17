# Self-contained multi-stage build: compiles the producer from source, then
# ships a static binary on a minimal distroless base.
FROM golang:1.24 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /reproapp .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /reproapp /reproapp
EXPOSE 8080
ENTRYPOINT ["/reproapp"]
