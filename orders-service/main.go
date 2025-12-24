package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/gorilla/mux"
	"github.com/gorilla/websocket"
	_ "github.com/lib/pq"
	"github.com/streadway/amqp"
)

type Order struct {
	ID          string `json:"id"`
	UserID      string `json:"user_id"`
	Amount      int64  `json:"amount"`
	Description string `json:"description"`
	Status      string `json:"status"`
	CreatedAt   string `json:"created_at"`
}

var db *sql.DB
var amqpConn *amqp.Connection
var wsUpgrader = websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}

type Hub struct {
	clients    map[*websocket.Conn]bool
	broadcast  chan []byte
	register   chan *websocket.Conn
	unregister chan *websocket.Conn
}

func newHub() *Hub {
	return &Hub{
		clients:    make(map[*websocket.Conn]bool),
		broadcast:  make(chan []byte),
		register:   make(chan *websocket.Conn),
		unregister: make(chan *websocket.Conn),
	}
}

func (h *Hub) run() {
	for {
		select {
		case c := <-h.register:
			h.clients[c] = true
		case c := <-h.unregister:
			if _, ok := h.clients[c]; ok {
				delete(h.clients, c)
				c.Close()
			}
		case msg := <-h.broadcast:
			for c := range h.clients {
				c.WriteMessage(websocket.TextMessage, msg)
			}
		}
	}
}

var hub = newHub()

func main() {
	var err error
	dbUrl := os.Getenv("DATABASE_URL")
	if dbUrl == "" {
		dbUrl = "postgres://gozon:gozonpass@localhost:5432/gozon?sslmode=disable"
	}
	db, err = sql.Open("postgres", dbUrl)
	if err != nil {
		log.Fatal(err)
	}

	mustExec(`
CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    amount BIGINT NOT NULL,
    description TEXT,
    status TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS outbox (
    id SERIAL PRIMARY KEY,
    aggregate_id TEXT,
    topic TEXT NOT NULL,
    payload JSONB NOT NULL,
    processed BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMP NOT NULL DEFAULT now()
);
`)

	amqpUrl := os.Getenv("RABBITMQ_URL")
	if amqpUrl == "" {
		amqpUrl = "amqp://guest:guest@localhost:5672/"
	}

	amqpConn = connectRabbitMQ(amqpUrl)

	go outboxDispatcher()

	go hub.run()

	go subscribePaymentResults()

	r := mux.NewRouter()
	r.HandleFunc("/orders", createOrder).Methods("POST")
	r.HandleFunc("/orders", listOrders).Methods("GET")
	r.HandleFunc("/orders/{id}", getOrder).Methods("GET")
	r.HandleFunc("/ws", wsHandler)
	addr := ":" + getEnv("PORT", "8100")
	log.Println("Orders service listening", addr)
	srv := &http.Server{Handler: r, Addr: addr, ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second}
	log.Fatal(srv.ListenAndServe())
}

func mustExec(q string) {
	if _, err := db.Exec(q); err != nil {
		log.Fatal("migrate:", err)
	}
}

func connectRabbitMQ(amqpUrl string) *amqp.Connection {
	for {
		conn, err := amqp.Dial(amqpUrl)
		if err == nil {
			log.Println("Connected to RabbitMQ")
			return conn
		}

		log.Println("RabbitMQ not ready, retrying in 5s:", err)
		time.Sleep(5 * time.Second)
	}
}

func getEnv(k, d string) string {
	v := os.Getenv(k)
	if v == "" {
		return d
	}
	return v
}

func createOrder(w http.ResponseWriter, r *http.Request) {
	var in struct {
		UserID      string `json:"user_id"`
		Amount      int64  `json:"amount"`
		Description string `json:"description"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	id := fmt.Sprintf("order-%d", time.Now().UnixNano())

	tx, err := db.Begin()
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	_, err = tx.Exec(`INSERT INTO orders (id, user_id, amount, description, status) VALUES ($1,$2,$3,$4,$5)`,
		id, in.UserID, in.Amount, in.Description, "NEW")
	if err != nil {
		tx.Rollback()
		http.Error(w, err.Error(), 500)
		return
	}
	payload := map[string]interface{}{"order_id": id, "user_id": in.UserID, "amount": in.Amount}
	pbytes, _ := json.Marshal(payload)
	_, err = tx.Exec(`INSERT INTO outbox (aggregate_id, topic, payload) VALUES ($1,$2,$3)`, id, "payment_tasks", pbytes)
	if err != nil {
		tx.Rollback()
		http.Error(w, err.Error(), 500)
		return
	}
	if err := tx.Commit(); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"id": id})
}

func listOrders(w http.ResponseWriter, r *http.Request) {
	rows, err := db.Query(`SELECT id,user_id,amount,description,status,created_at FROM orders ORDER BY created_at DESC`)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	defer rows.Close()
	out := []Order{}
	for rows.Next() {
		var o Order
		var t time.Time
		rows.Scan(&o.ID, &o.UserID, &o.Amount, &o.Description, &o.Status, &t)
		o.CreatedAt = t.Format(time.RFC3339)
		out = append(out, o)
	}
	json.NewEncoder(w).Encode(out)
}

func getOrder(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]
	var o Order
	var t time.Time
	err := db.QueryRow(`SELECT id,user_id,amount,description,status,created_at FROM orders WHERE id=$1`, id).Scan(
		&o.ID, &o.UserID, &o.Amount, &o.Description, &o.Status, &t)
	if err != nil {
		http.Error(w, err.Error(), 404)
		return
	}
	o.CreatedAt = t.Format(time.RFC3339)
	json.NewEncoder(w).Encode(o)
}

func outboxDispatcher() {
	ch, err := amqpConn.Channel()
	if err != nil {
		log.Println("outbox dispatcher chan:", err)
		return
	}
	defer ch.Close()
	ch.ExchangeDeclare("payment_tasks", "fanout", true, false, false, false, nil)

	for {
		rows, err := db.Query(`SELECT id,topic,payload FROM outbox WHERE processed=false ORDER BY id LIMIT 10`)
		if err != nil {
			log.Println("outbox query:", err)
			time.Sleep(2 * time.Second)
			continue
		}
		var ids []int
		for rows.Next() {
			var id int
			var topic string
			var payloadBytes []byte
			rows.Scan(&id, &topic, &payloadBytes)
			ids = append(ids, id)
			err = ch.Publish(topic, "", false, false, amqp.Publishing{ContentType: "application/json", Body: payloadBytes, DeliveryMode: amqp.Persistent})
			if err != nil {
				log.Println("publish err:", err)
				continue
			}
			if _, err := db.Exec(`UPDATE outbox SET processed=true WHERE id=$1`, id); err != nil {
				log.Println("mark outbox processed:", err)
			}
		}
		rows.Close()
		if len(ids) == 0 {
			time.Sleep(1 * time.Second)
		}
	}
}

func subscribePaymentResults() {
	ch, err := amqpConn.Channel()
	if err != nil {
		log.Println("subscribe chan:", err)
		return
	}
	defer ch.Close()
	err = ch.ExchangeDeclare("payments_results", "fanout", true, false, false, false, nil)
	if err != nil {
		log.Println("exchange declare:", err)
		return
	}
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		log.Println("queue:", err)
		return
	}
	err = ch.QueueBind(q.Name, "", "payments_results", false, nil)
	if err != nil {
		log.Println("bind:", err)
		return
	}
	msgs, err := ch.Consume(q.Name, "", true, false, false, false, nil)
	if err != nil {
		log.Println("consume:", err)
		return
	}
	for d := range msgs {
		var payload struct {
			OrderID string `json:"order_id"`
			Status  string `json:"status"`
		}
		json.Unmarshal(d.Body, &payload)
		if payload.OrderID == "" {
			continue
		}
		_, err := db.Exec(`UPDATE orders SET status=$1 WHERE id=$2 AND status<>$1`, payload.Status, payload.OrderID)
		if err != nil {
			log.Println("update order:", err)
			continue
		}
		b, _ := json.Marshal(payload)
		hub.broadcast <- b
	}
}

func wsHandler(w http.ResponseWriter, r *http.Request) {
	c, err := wsUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	hub.register <- c
	for {
		_, _, err := c.ReadMessage()
		if err != nil {
			hub.unregister <- c
			break
		}
	}
}
