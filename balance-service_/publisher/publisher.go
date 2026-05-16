package publisher

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/sirupsen/logrus"
)

type EventPublisher struct {
	conn    *amqp.Connection
	channel *amqp.Channel
	queue   string
	log     *logrus.Entry
}

func NewEventPublisher(amqpURL, queue string) (*EventPublisher, error) {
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
		queue, // имя очереди
		true,  // durable
		false, // delete when unused
		false, // exclusive
		false, // no-wait
		nil,   // arguments
	)
	if err != nil {
		ch.Close()
		conn.Close()
		return nil, fmt.Errorf("не удалось объявить очередь: %w", err)
	}

	return &EventPublisher{
		conn:    conn,
		channel: ch,
		queue:   queue,
		log:     logrus.WithField("component", "rabbitmq-publisher"),
	}, nil
}

func (p *EventPublisher) Publish(ctx context.Context, eventType string, userID, amount string) error {
	body, err := json.Marshal(map[string]string{
		"event_type": eventType,
		"user_id":    userID,
		"amount":     amount,
	})
	if err != nil {
		return err
	}

	err = p.channel.PublishWithContext(ctx,
		"",      // exchange
		p.queue, // routing key
		false,   // mandatory
		false,   // immediate
		amqp.Publishing{
			ContentType:  "application/json",
			Body:         body,
			DeliveryMode: amqp.Persistent,
			Timestamp:    time.Now(),
		})
	if err != nil {
		return err
	}

	p.log.Infof("Опубликовано событие %s для пользователя %s", eventType, userID)
	return nil
}

func (p *EventPublisher) Close() {
	if p.channel != nil {
		p.channel.Close()
	}
	if p.conn != nil {
		p.conn.Close()
	}
}
