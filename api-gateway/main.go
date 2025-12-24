package main

import (
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
)

func proxy(target string) *httputil.ReverseProxy {
	u, _ := url.Parse(target)
	return httputil.NewSingleHostReverseProxy(u)
}

func main() {
	orders := os.Getenv("ORDERS_URL")
	payments := os.Getenv("PAYMENTS_URL")
	if orders == "" {
		orders = "http://localhost:8100"
	}
	if payments == "" {
		payments = "http://localhost:8200"
	}

	http.Handle("/orders/", proxy(orders))
	http.Handle("/orders", proxy(orders))
	http.Handle("/payments/", http.StripPrefix("/payments", proxy(payments)))
	http.Handle("/payments", proxy(payments))
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "GoZon API Gateway\n")
	})

	log.Println("API Gateway listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
