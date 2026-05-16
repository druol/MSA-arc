package main

import (
	"context"
	"lab_5/1/aggregate"
	"lab_5/1/api"
	"lab_5/1/metrics"
	"lab_5/1/projection"
	"lab_5/1/publisher"
	"lab_5/1/repository"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/EventStore/EventStore-Client-Go/v3/esdb"
	"github.com/gorilla/mux"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"
)

var log = logrus.New()

func main() {
	// Настройка логирования
	log.SetFormatter(&logrus.JSONFormatter{})
	log.SetLevel(logrus.DebugLevel)
	log.Info("Запуск баланс-сервиса...")

	// Подключение к EventStoreDB
	eventStoreConnStr := getEnv("EVENTSTORE_DB_CONNECTION_STRING", "esdb://localhost:2113?tls=false")
	settings, err := esdb.ParseConnectionString(eventStoreConnStr)
	if err != nil {
		log.Fatalf("Не удалось разобрать строку подключения: %v", err)
	}
	db, err := esdb.NewClient(settings)
	if err != nil {
		log.Fatalf("Не удалось подключиться к EventStoreDB: %v", err)
	}
	defer db.Close()

	// Подключение к PostgreSQL
	postgresConnStr := "postgres://postgres:postgres@127.0.0.1:5433/balance_read_db?sslmode=disable"
	pool, err := pgxpool.New(context.Background(), postgresConnStr)
	if err != nil {
		log.Fatalf("Не удалось подключиться к PostgreSQL, не пингуется: %v", err)
	}
	defer pool.Close()

	if err := pool.Ping(context.Background()); err != nil {
		log.Info("Ошибка подключения к PostgreSQL")
	}
	log.Info("Успешное подключение к PostgreSQL")

	// Инициализация репозиториев read-моделей
	balanceViewRepo := repository.NewBalanceViewRepository(pool)
	balanceHistoryRepo := repository.NewBalanceHistoryRepository(pool)

	// Запуск проекции в фоне (обработка событий из EventStoreDB)
	proj := projection.NewProjection(db, balanceViewRepo, balanceHistoryRepo, log)
	go func() {
		log.Info("Запуск проекции...")
		if err := proj.Start(context.Background()); err != nil {
			log.Fatalf("Проекция остановилась с ошибкой: %v", err)
		}
	}()

	// ---------------- Создаём publisher для RabbitMQ ----------------
	rabbitURL := "amqp://guest:guest@localhost:5672/" // локальный RabbitMQ
	publisher, err := publisher.NewEventPublisher(rabbitURL, "balance-events")
	if err != nil {
		log.Fatalf("Не удалось создать Publisher для RabbitMQ: %v", err)
	}
	defer publisher.Close()

	// Инициализация агрегата с publisher'ом
	agg := aggregate.NewBalanceAggregate(db, publisher)
	// --------------------------------

	// Настройка маршрутизатора
	router := mux.NewRouter()

	// Command API
	cmdHandler := api.NewCommandHandler(agg, log)
	router.HandleFunc("/balances/{userId}/create", cmdHandler.CreateBalance).Methods("POST")
	router.HandleFunc("/balances/{userId}/credit", cmdHandler.CreditBalance).Methods("POST")
	router.HandleFunc("/balances/{userId}/debit", cmdHandler.DebitBalance).Methods("POST")

	// Query API
	queryHandler := api.NewQueryHandler(balanceViewRepo, balanceHistoryRepo, log)
	router.HandleFunc("/balances/{userId}", queryHandler.GetBalance).Methods("GET")
	router.HandleFunc("/balances/{userId}/history", queryHandler.GetHistory).Methods("GET")

	metrics.Init()
	router.Handle("/metrics", metrics.Handler())

	// Запуск HTTP-сервера
	serverPort := getEnv("SERVER_PORT", ":8081")
	log.Infof("HTTP-сервер запущен на порту %s", serverPort)
	go func() {
		if err := http.ListenAndServe(serverPort, router); err != nil {
			log.Fatalf("Ошибка HTTP-сервера: %v", err)
		}
	}()

	// Graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Info("Получен сигнал завершения. Останавливаем сервис...")
	// Здесь можно добавить логику корректного завершения
}

func getEnv(key, defaultValue string) string {
	if value, exists := os.LookupEnv(key); exists {
		return value
	}
	return defaultValue
}
