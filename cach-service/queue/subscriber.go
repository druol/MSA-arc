package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"msa/cache-service/cache"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/sirupsen/logrus"
)

type Subscriber struct {
	conn    *amqp.Connection
	channel *amqp.Channel
	queue   string
	cache   *cache.Cache
	log     *logrus.Entry
}

type eventMessage struct {
	EventType string `json:"event_type"`
	UserID    string `json:"user_id"`
}

func NewSubscriber(amqpURL, queueName string, c *cache.Cache, log *logrus.Logger) (*Subscriber, error) {
	conn, err := amqp.Dial(amqpURL)
	if err != nil {
		return nil, fmt.Errorf("не удалось подключиться к RabbitMQ: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("не удалось открыть канал: %w", err)
	}
	_, err = ch.QueueDeclare(
		queueName,
		true,  // durable
		false, // delete when unused
		false, // exclusive
		false, // no-wait
		nil,
	)
	if err != nil {
		ch.Close()
		conn.Close()
		return nil, err
	}
	return &Subscriber{
		conn:    conn,
		channel: ch,
		queue:   queueName,
		cache:   c,
		log:     log.WithField("component", "queue-subscriber"),
	}, nil
}

func (s *Subscriber) Start(ctx context.Context) error {
	msgs, err := s.channel.Consume(
		s.queue,
		"",    // consumer
		true,  // auto-ack
		false, // exclusive
		false, // no-local
		false, // no-wait
		nil,
	)
	if err != nil {
		return fmt.Errorf("ошибка Consume: %w", err)
	}

	s.log.Info("Подписчик RabbitMQ запущен, ожидание событий...")

	for {
		select {
		case <-ctx.Done():
			return nil
		case msg, ok := <-msgs:
			if !ok {
				return fmt.Errorf("канал доставки закрыт")
			}
			s.handleMessage(msg)
		}
	}
}

func (s *Subscriber) handleMessage(msg amqp.Delivery) {
	var evt eventMessage
	if err := json.Unmarshal(msg.Body, &evt); err != nil {
		s.log.Errorf("Ошибка разбора сообщения: %v", err)
		return
	}

	s.log.Infof("Получено событие: %s для пользователя %s", evt.EventType, evt.UserID)
	// Инвалидация кэша – удаляем запись о балансе этого пользователя
	s.cache.Delete(evt.UserID)
}

func (s *Subscriber) Close() {
	if s.channel != nil {
		s.channel.Close()
	}
	if s.conn != nil {
		s.conn.Close()
	}
}
