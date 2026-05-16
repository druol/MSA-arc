package main

import (
	"context"
	"msa/cache-service/cache"
	"msa/cache-service/handlers"
	"msa/cache-service/metrics"
	"msa/cache-service/queue"

	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gorilla/mux"
	"github.com/sirupsen/logrus"
)

var log = logrus.New()

func main() {
	log.SetFormatter(&logrus.JSONFormatter{})
	log.SetLevel(logrus.InfoLevel)
	log.Info("Запуск Cache Service...")

	// Инициализация метрик
	metrics.Init()

	// Создаём кэш с TTL 30 секунд и очисткой каждые 60 секунд
	balanceCache := cache.New(30*time.Second, 60*time.Second)

	// Подключаемся к RabbitMQ для инвалидации кэша
	rabbitURL := "amqp://guest:guest@localhost:5672/"
	queueName := "balance-events"
	sub, err := queue.NewSubscriber(rabbitURL, queueName, balanceCache, log)
	if err != nil {
		log.Fatalf("Не удалось создать подписчика: %v", err)
	}
	defer sub.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Запускаем прослушивание очереди в фоне
	go func() {
		if err := sub.Start(ctx); err != nil {
			log.Errorf("Ошибка подписчика: %v", err)
		}
	}()

	// Инициализируем HTTP-обработчики
	handler := handlers.NewHandler(balanceCache, log)

	router := mux.NewRouter()
	router.HandleFunc("/balances/{userId}", handler.GetBalance).Methods("GET")
	router.Handle("/metrics", metrics.Handler()) // эндпоинт для Prometheus

	server := &http.Server{
		Addr:         ":8082",
		Handler:      router,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  15 * time.Second,
	}

	// Запуск сервера
	go func() {
		log.Infof("HTTP-сервер запущен на :8082")
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Ошибка HTTP-сервера: %v", err)
		}
	}()

	// Graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Info("Завершение работы...")
	ctxShutdown, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()
	server.Shutdown(ctxShutdown)
}
