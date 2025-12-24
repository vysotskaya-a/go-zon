
FROM golang:1.21-alpine AS build
WORKDIR /app
COPY . .
RUN go build -o /orders-service main.go

FROM alpine:3.18
COPY --from=build /orders-service /orders-service
EXPOSE 8100
CMD ["/orders-service"]
