
FROM golang:1.21-alpine AS build
WORKDIR /app
COPY . .
RUN go build -o /api-gateway main.go

FROM alpine:3.18
COPY --from=build /api-gateway /api-gateway
EXPOSE 8080
CMD ["/api-gateway"]
