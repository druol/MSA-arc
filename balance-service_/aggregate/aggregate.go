package aggregate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"lab_5/1/command"
	"lab_5/1/event"
	"lab_5/1/publisher"

	"math/big"
	"strings"
	"time"

	"github.com/EventStore/EventStore-Client-Go/v3/esdb"
	"github.com/sirupsen/logrus"
)

func isResourceNotFound(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "ResourceNotFound") || strings.Contains(s, "not found")
}

type BalanceAggregate struct {
	db        *esdb.Client
	publisher *publisher.EventPublisher
	log       *logrus.Entry
}

func NewBalanceAggregate(db *esdb.Client, publisher *publisher.EventPublisher) *BalanceAggregate {
	return &BalanceAggregate{
		db:        db,
		publisher: publisher,
		log:       logrus.WithField("component", "aggregate"),
	}
}

func (agg *BalanceAggregate) HandleCreateBalance(ctx context.Context, cmd command.CreateBalanceCommand) error {
	agg.log.Debugf("Обработка команды CreateBalance для пользователя %s", cmd.UserID)
	streamName := agg.streamName(cmd.UserID)

	exists, err := agg.streamExists(ctx, streamName)
	if err != nil {
		return fmt.Errorf("ошибка проверки существования баланса: %w", err)
	}
	if exists {
		return fmt.Errorf("баланс для пользователя %s уже существует", cmd.UserID)
	}

	evt := event.BalanceCreatedEvent{
		UserID:    cmd.UserID,
		Timestamp: time.Now().UTC(),
	}
	if err := agg.appendEvent(ctx, streamName, "BalanceCreated", evt); err != nil {
		return fmt.Errorf("ошибка сохранения события BalanceCreated: %w", err)
	}
	agg.log.Infof("Баланс создан для пользователя %s", cmd.UserID)

	agg.log.Infof("Пытаемся опубликовать событие BalanceCreated для пользователя %s", cmd.UserID)
	agg.publisher.Publish(ctx, "BalanceCreated", cmd.UserID, "0")
	agg.log.Infof("Успешно опубликовали событие BalanceCreated для пользователя %s", cmd.UserID)
	return nil
}

func (agg *BalanceAggregate) HandleCreditBalance(ctx context.Context, cmd command.CreditBalanceCommand) error {
	agg.log.Debugf("Обработка команды CreditBalance: пользователь %s, сумма %s", cmd.UserID, cmd.Amount.String())
	if cmd.Amount.Cmp(big.NewFloat(0)) <= 0 {
		return fmt.Errorf("сумма пополнения должна быть положительной")
	}
	streamName := agg.streamName(cmd.UserID)

	currentBalance, err := agg.currentBalance(ctx, streamName)
	if err != nil {
		return fmt.Errorf("ошибка восстановления состояния агрегата: %w", err)
	}
	if currentBalance == nil {
		return fmt.Errorf("баланс для пользователя %s не найден", cmd.UserID)
	}

	evt := event.BalanceCreditedEvent{
		UserID:    cmd.UserID,
		Amount:    cmd.Amount,
		Timestamp: time.Now().UTC(),
	}
	if err := agg.appendEvent(ctx, streamName, "BalanceCredited", evt); err != nil {
		return fmt.Errorf("ошибка сохранения события BalanceCredited: %w", err)
	}

	agg.publisher.Publish(ctx, "BalanceCredited", cmd.UserID, cmd.Amount.String())
	agg.log.Infof("Баланс пользователя %s пополнен на %s", cmd.UserID, cmd.Amount.String())
	return nil
}

func (agg *BalanceAggregate) HandleDebitBalance(ctx context.Context, cmd command.DebitBalanceCommand) error {
	agg.log.Debugf("Обработка команды DebitBalance: пользователь %s, сумма %s", cmd.UserID, cmd.Amount.String())
	if cmd.Amount.Cmp(big.NewFloat(0)) <= 0 {
		return fmt.Errorf("сумма списания должна быть положительной")
	}
	streamName := agg.streamName(cmd.UserID)

	currentBalance, err := agg.currentBalance(ctx, streamName)
	if err != nil {
		return fmt.Errorf("ошибка восстановления состояния агрегата: %w", err)
	}
	if currentBalance == nil {
		return fmt.Errorf("баланс для пользователя %s не найден", cmd.UserID)
	}
	if currentBalance.Cmp(cmd.Amount) < 0 {
		return fmt.Errorf("недостаточно средств: баланс %s, запрошено %s", currentBalance.String(), cmd.Amount.String())
	}

	evt := event.BalanceDebitedEvent{
		UserID:    cmd.UserID,
		Amount:    cmd.Amount,
		Timestamp: time.Now().UTC(),
	}
	if err := agg.appendEvent(ctx, streamName, "BalanceDebited", evt); err != nil {
		return fmt.Errorf("ошибка сохранения события BalanceDebited: %w", err)
	}

	agg.publisher.Publish(ctx, "BalanceDebited", cmd.UserID, cmd.Amount.String())

	agg.log.Infof("С баланса пользователя %s списано %s", cmd.UserID, cmd.Amount.String())
	return nil
}

func (agg *BalanceAggregate) streamName(userID string) string {
	return fmt.Sprintf("balance-%s", userID)
}

func (agg *BalanceAggregate) streamExists(ctx context.Context, streamName string) (bool, error) {
	stream, err := agg.db.ReadStream(ctx, streamName, esdb.ReadStreamOptions{
		Direction: esdb.Forwards,
		From:      esdb.Start{},
	}, 1)
	if err != nil {
		if isResourceNotFound(err) {
			return false, nil
		}
		return false, err
	}
	defer stream.Close()
	_, err = stream.Recv()
	if err != nil {
		if isResourceNotFound(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}
func (agg *BalanceAggregate) currentBalance(ctx context.Context, streamName string) (*big.Float, error) {
	stream, err := agg.db.ReadStream(ctx, streamName, esdb.ReadStreamOptions{
		Direction: esdb.Forwards,
		From:      esdb.Start{},
	}, 100)
	if err != nil {
		if isResourceNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	defer stream.Close()

	balance := big.NewFloat(0)
	for {
		resolvedEvent, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		if resolvedEvent.Event == nil {
			continue
		}

		var evt interface{}
		switch resolvedEvent.Event.EventType {
		case "BalanceCreated":
			evt = &event.BalanceCreatedEvent{}
		case "BalanceCredited":
			evt = &event.BalanceCreditedEvent{}
		case "BalanceDebited":
			evt = &event.BalanceDebitedEvent{}
		default:
			continue
		}
		if err := json.Unmarshal(resolvedEvent.Event.Data, evt); err != nil {
			agg.log.Errorf("Ошибка десериализации события: %v", err)
			continue
		}
		switch e := evt.(type) {
		case *event.BalanceCreditedEvent:
			balance.Add(balance, e.Amount)
		case *event.BalanceDebitedEvent:
			balance.Sub(balance, e.Amount)
		}
	}
	return balance, nil
}

func (agg *BalanceAggregate) appendEvent(ctx context.Context, streamName, eventType string, data interface{}) error {
	dataBytes, err := json.Marshal(data)
	if err != nil {
		return err
	}

	eventData := esdb.EventData{
		ContentType: esdb.ContentTypeJson,
		EventType:   eventType,
		Data:        dataBytes,
	}

	_, err = agg.db.AppendToStream(ctx, streamName, esdb.AppendToStreamOptions{
		ExpectedRevision: esdb.Any{},
	}, eventData)
	return err
}

type EventPublisher interface {
	Publish(ctx context.Context, eventType string, userID string, amount string) error
}
