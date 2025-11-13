FROM golang:1.21-alpine AS build
WORKDIR /app

# dependencies
COPY go.mod .
COPY go.sum .
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /bin/agent ./cmd/agent

FROM alpine:3.18
RUN apk add --no-cache ca-certificates
COPY --from=build /bin/agent /bin/agent
ENV TZ=UTC
ENTRYPOINT ["/bin/agent"]