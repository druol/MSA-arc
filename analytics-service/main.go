package main

import (
	"context"
	"encoding/json"
	metrics "msa/analytics/mertics"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"

	"github.com/gorilla/mux"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/sirupsen/logrus"
)

var log = logrus.New()

// Статистика по одному пользователю
type UserStats struct {
	UserID        string  `json:"user_id"`
	TotalCredited float64 `json:"total_credited"`
	TotalDebited  float64 `json:"total_debited"`
}

// Хранилище статистики (in-memory)
var (
	stats   = make(map[string]*UserStats)
	statsMu sync.RWMutex
)

func main() {
	log.SetFormatter(&logrus.JSONFormatter{})
	log.SetLevel(logrus.InfoLevel)
	log.Info("Запуск Analytics Service...")

	// Подключение к RabbitMQ
	conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")
	if err != nil {
		log.Fatalf("Не удалось подключиться к RabbitMQ: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("Не удалось открыть канал: %v", err)
	}
	defer ch.Close()

	queueName := "balance-events"
	_, err = ch.QueueDeclare(
		queueName,
		true,  // durable
		false, // delete when unused
		false, // exclusive
		false, // no-wait
		nil,
	)
	if err != nil {
		log.Fatalf("Не удалось объявить очередь: %v", err)
	}

	msgs, err := ch.Consume(
		queueName,
		"",   // consumer
		true, // auto-ack
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		log.Fatalf("Не удалось подписаться на очередь: %v", err)
	}

	log.Info("Analytics Service запущен, ожидание событий...")

	// HTTP роутер
	r := mux.NewRouter()
	r.HandleFunc("/health", healthHandler)
	r.HandleFunc("/analytics", getAllStatsHandler)
	r.HandleFunc("/analytics/{userId}", getStatsHandler)

	// Инициализация метрик Prometheus
	metrics.Init()
	r.Handle("/metrics", metrics.Handler())

	go func() {
		log.Info("HTTP сервер запущен на :8084")
		if err := http.ListenAndServe(":8084", r); err != nil {
			log.Fatalf("Ошибка HTTP-сервера: %v", err)
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigChan
		log.Info("Завершение работы...")
		cancel()
	}()

	// Обработка сообщений
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-msgs:
			if !ok {
				log.Warn("Канал сообщений закрыт")
				return
			}
			handleMessage(msg)
		}
	}
}

type eventMsg struct {
	EventType string `json:"event_type"`
	UserID    string `json:"user_id"`
	Amount    string `json:"amount"`
}

func handleMessage(msg amqp.Delivery) {
	var ev eventMsg
	if err := json.Unmarshal(msg.Body, &ev); err != nil {
		log.Errorf("Ошибка разбора сообщения: %v", err)
		return
	}

	// Конвертируем строку в float64
	amount, err := strconv.ParseFloat(ev.Amount, 64)
	if err != nil {
		log.Errorf("Некорректная сумма '%s': %v", ev.Amount, err)
		return
	}

	statsMu.Lock()
	defer statsMu.Unlock()

	us, exists := stats[ev.UserID]
	if !exists {
		us = &UserStats{UserID: ev.UserID}
		stats[ev.UserID] = us
	}

	switch ev.EventType {
	case "BalanceCredited":
		us.TotalCredited += amount
		log.Infof("Аналитика: пользователь %s, пополнение на %.2f (всего пополнено: %.2f)", ev.UserID, amount, us.TotalCredited)
	case "BalanceDebited":
		us.TotalDebited += amount
		log.Infof("Аналитика: пользователь %s, списание на %.2f (всего списано: %.2f)", ev.UserID, amount, us.TotalDebited)
	case "BalanceCreated":
		// не учитываем
		return
	default:
		return
	}

	// Обновляем метрики Prometheus
	metrics.EventsTotal.WithLabelValues(ev.EventType).Inc()

	// Пересчитываем общие суммы
	var totalCred, totalDeb float64
	for _, s := range stats {
		totalCred += s.TotalCredited
		totalDeb += s.TotalDebited
	}
	metrics.TotalCredited.Set(totalCred)
	metrics.TotalDebited.Set(totalDeb)
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("OK"))
}

func getAllStatsHandler(w http.ResponseWriter, r *http.Request) {
	statsMu.RLock()
	defer statsMu.RUnlock()

	list := make([]*UserStats, 0, len(stats))
	for _, s := range stats {
		list = append(list, s)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(list)
}

func getStatsHandler(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	userID := vars["userId"]

	statsMu.RLock()
	defer statsMu.RUnlock()

	us, exists := stats[userID]
	if !exists {
		w.WriteHeader(http.StatusNotFound)
		w.Write([]byte(`{"error":"user not found"}`))
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(us)
}
