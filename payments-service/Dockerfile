
FROM golang:1.21-alpine AS build
WORKDIR /app
COPY . .
RUN go build -o /payments-service main.go

FROM alpine:3.18
COPY --from=build /payments-service /payments-service
EXPOSE 8200
CMD ["/payments-service"]
