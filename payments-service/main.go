package main

import (
	"database/sql"
	"encoding/json"

	"log"
	"net/http"
	"os"
	"time"

	"github.com/gorilla/mux"
	_ "github.com/lib/pq"
	"github.com/streadway/amqp"
)

var db *sql.DB
var amqpConn *amqp.Connection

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
CREATE TABLE IF NOT EXISTS accounts (
    user_id TEXT PRIMARY KEY,
    balance BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMP NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS payments_inbox (
    msg_id TEXT PRIMARY KEY,
    order_id TEXT,
    payload JSONB NOT NULL,
    received_at TIMESTAMP NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS payments_outbox (
    id SERIAL PRIMARY KEY,
    topic TEXT NOT NULL,
    payload JSONB NOT NULL,
    processed BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMP NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS payments_log (
    order_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    amount BIGINT NOT NULL,
    processed_at TIMESTAMP NOT NULL DEFAULT now()
);
`)

	amqpUrl := os.Getenv("RABBITMQ_URL")
	if amqpUrl == "" {
		amqpUrl = "amqp://guest:guest@localhost:5672/"
	}

	amqpConn = connectRabbitMQ(amqpUrl)
	go consumePaymentTasks()

	r := mux.NewRouter()
	r.HandleFunc("/accounts", createAccount).Methods("POST")
	r.HandleFunc("/accounts/topup", topup).Methods("POST")
	r.HandleFunc("/accounts/{user_id}/balance", getBalance).Methods("GET")
	addr := ":" + getEnv("PORT", "8200")
	log.Println("Payments service listening", addr)
	srv := &http.Server{Handler: r, Addr: addr, ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second}
	log.Fatal(srv.ListenAndServe())
}

func mustExec(q string) {
	if _, err := db.Exec(q); err != nil {
		log.Fatal("migrate:", err)
	}
}

func getEnv(k, d string) string {
	v := os.Getenv(k)
	if v == "" {
		return d
	}
	return v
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

func createAccount(w http.ResponseWriter, r *http.Request) {
	var in struct {
		UserID string `json:"user_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	_, err := db.Exec(`INSERT INTO accounts (user_id,balance) VALUES ($1,0) ON CONFLICT DO NOTHING`, in.UserID)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	w.WriteHeader(201)
	json.NewEncoder(w).Encode(map[string]string{"user_id": in.UserID})
}

func topup(w http.ResponseWriter, r *http.Request) {
	var in struct {
		UserID string `json:"user_id"`
		Amount int64  `json:"amount"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	_, err := db.Exec(`INSERT INTO accounts (user_id,balance) VALUES ($1,$2) ON CONFLICT (user_id) DO UPDATE SET balance = accounts.balance + EXCLUDED.balance, updated_at=now()`, in.UserID, in.Amount)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	w.WriteHeader(200)
	json.NewEncoder(w).Encode(map[string]interface{}{"user_id": in.UserID, "amount": in.Amount})
}

func getBalance(w http.ResponseWriter, r *http.Request) {
	user := mux.Vars(r)["user_id"]
	var bal int64
	err := db.QueryRow(`SELECT balance FROM accounts WHERE user_id=$1`, user).Scan(&bal)
	if err == sql.ErrNoRows {
		http.Error(w, "not found", 404)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	json.NewEncoder(w).Encode(map[string]interface{}{"user_id": user, "balance": bal})
}

func consumePaymentTasks() {
	ch, err := amqpConn.Channel()
	if err != nil {
		log.Println("amqp channel:", err)
		return
	}
	defer ch.Close()
	ch.ExchangeDeclare("payment_tasks", "fanout", true, false, false, false, nil)
	q, err := ch.QueueDeclare("payments_tasks_queue", true, false, false, false, nil)
	if err != nil {
		log.Println("queue declare:", err)
		return
	}
	ch.QueueBind(q.Name, "", "payment_tasks", false, nil)
	msgs, err := ch.Consume(q.Name, "", false, false, false, false, nil)
	if err != nil {
		log.Println("consume:", err)
		return
	}
	for d := range msgs {
		var payload struct {
			OrderID string `json:"order_id"`
			UserID  string `json:"user_id"`
			Amount  int64  `json:"amount"`
		}
		json.Unmarshal(d.Body, &payload)
		if payload.OrderID == "" {
			d.Ack(false)
			continue
		}
		tx, err := db.Begin()
		if err != nil {
			log.Println("tx begin:", err)
			d.Nack(false, false)
			continue
		}
		var exists bool
		err = tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM payments_inbox WHERE msg_id=$1)`, payload.OrderID).Scan(&exists)
		if err != nil {
			tx.Rollback()
			d.Nack(false, false)
			continue
		}
		if exists {
			tx.Commit()
			d.Ack(false)
			continue
		}
		_, err = tx.Exec(`INSERT INTO payments_inbox (msg_id, order_id, payload) VALUES ($1,$2,$3)`, payload.OrderID, payload.OrderID, d.Body)
		if err != nil {
			tx.Rollback()
			d.Nack(false, false)
			continue
		}
		var userBalance int64
		err = tx.QueryRow(`SELECT balance FROM accounts WHERE user_id=$1 FOR UPDATE`, payload.UserID).Scan(&userBalance)
		if err == sql.ErrNoRows {
			sendResultOutboxTx(tx, payload.OrderID, "CANCELLED")
			tx.Commit()
			d.Ack(false)
			continue
		}
		if userBalance < payload.Amount {
			sendResultOutboxTx(tx, payload.OrderID, "CANCELLED")
			tx.Commit()
			d.Ack(false)
			continue
		}
		_, err = tx.Exec(`UPDATE accounts SET balance = balance - $1, updated_at=now() WHERE user_id=$2`, payload.Amount, payload.UserID)
		if err != nil {
			tx.Rollback()
			d.Nack(false, false)
			continue
		}
		_, err = tx.Exec(`INSERT INTO payments_log (order_id, status, amount) VALUES ($1,$2,$3) ON CONFLICT (order_id) DO NOTHING`, payload.OrderID, "FINISHED", payload.Amount)
		if err != nil {
			tx.Rollback()
			d.Nack(false, false)
			continue
		}
		sendResultOutboxTx(tx, payload.OrderID, "FINISHED")
		if err := tx.Commit(); err != nil {
			log.Println("tx commit:", err)
			d.Nack(false, false)
			continue
		}
		d.Ack(false)
	}
}

func sendResultOutboxTx(tx *sql.Tx, orderID, status string) error {
	payload := map[string]interface{}{"order_id": orderID, "status": status}
	pbytes, _ := json.Marshal(payload)
	_, err := tx.Exec(`INSERT INTO payments_outbox (topic,payload) VALUES ($1,$2)`, "payments_results", pbytes)
	return err
}

func init() {
	go func() {
		for db == nil || amqpConn == nil {
			time.Sleep(200 * time.Millisecond)
		}
		ch, err := amqpConn.Channel()
		if err != nil {
			log.Println("outbox dispatcher chan:", err)
			return
		}
		defer ch.Close()
		ch.ExchangeDeclare("payments_results", "fanout", true, false, false, false, nil)
		for {
			rows, err := db.Query(`SELECT id,payload FROM payments_outbox WHERE processed=false ORDER BY id LIMIT 10`)
			if err != nil {
				log.Println("outbox query:", err)
				time.Sleep(2 * time.Second)
				continue
			}
			var ids []int
			for rows.Next() {
				var id int
				var payloadBytes []byte
				rows.Scan(&id, &payloadBytes)
				ids = append(ids, id)
				err = ch.Publish("payments_results", "", false, false, amqp.Publishing{ContentType: "application/json", Body: payloadBytes, DeliveryMode: amqp.Persistent})
				if err != nil {
					log.Println("publish:", err)
					continue
				}
				if _, err := db.Exec(`UPDATE payments_outbox SET processed=true WHERE id=$1`, id); err != nil {
					log.Println("mark processed:", err)
				}
			}
			rows.Close()
			if len(ids) == 0 {
				time.Sleep(1 * time.Second)
			}
		}
	}()
}
