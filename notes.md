
To run multiple instances of orders service with docker-compose v2, use:
`docker compose up --scale orders=3 --build`
When multiple orders instances run, each will create its own exclusive queue bound to the fanout exchange `payments_results` and receive notifications to deliver to connected websocket clients.
