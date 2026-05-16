package projection

import (
	"context"
	"encoding/json"
	"lab_5/1/event"
	"lab_5/1/repository"
	"math/big"
	"sync"

	"github.com/EventStore/EventStore-Client-Go/v3/esdb"
	"github.com/sirupsen/logrus"
)

type Projection struct {
	db                 *esdb.Client
	balanceViewRepo    *repository.BalanceViewRepository
	balanceHistoryRepo *repository.BalanceHistoryRepository
	log                *logrus.Entry
	lastPosition       esdb.Position
	mu                 sync.Mutex
}

func NewProjection(
	db *esdb.Client,
	viewRepo *repository.BalanceViewRepository,
	historyRepo *repository.BalanceHistoryRepository,
	log *logrus.Logger,
) *Projection {
	return &Projection{
		db:                 db,
		balanceViewRepo:    viewRepo,
		balanceHistoryRepo: historyRepo,
		log:                log.WithField("component", "projection"),
	}
}

func (p *Projection) Start(ctx context.Context) error {
	// Подписываемся на все события
	options := esdb.SubscribeToAllOptions{
		From:           esdb.Start{}, // начинаем с самого начала
		ResolveLinkTos: true,
	}
	sub, err := p.db.SubscribeToAll(ctx, options)
	if err != nil {
		return err
	}
	defer sub.Close()

	p.log.Info("Проекция запущена и ожидает события...")

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		event := sub.Recv()
		if event.SubscriptionDropped != nil {
			p.log.Errorf("Подписка прервана: %v", event.SubscriptionDropped.Error)
			return event.SubscriptionDropped.Error
		}

		if event.EventAppeared != nil {
			resolvedEvent := event.EventAppeared
			p.handleEvent(resolvedEvent)
		}
	}
}

func (p *Projection) handleEvent(resolvedEvent *esdb.ResolvedEvent) {
	recordedEvent := resolvedEvent.Event

	// Обрабатываем только наши события
	if !isOurEvent(recordedEvent.EventType) {
		return
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	// Обновляем позицию для возможности возобновления с последнего обработанного события
	if resolvedEvent.OriginalEvent().Position.Commit > 0 {
		p.lastPosition = resolvedEvent.OriginalEvent().Position
	}

	var domainEvent interface{}
	switch recordedEvent.EventType {
	case "BalanceCreated":
		domainEvent = &event.BalanceCreatedEvent{}
	case "BalanceCredited":
		domainEvent = &event.BalanceCreditedEvent{}
	case "BalanceDebited":
		domainEvent = &event.BalanceDebitedEvent{}
	default:
		return
	}

	if err := json.Unmarshal(recordedEvent.Data, domainEvent); err != nil {
		p.log.Errorf("Ошибка десериализации события %s: %v", recordedEvent.EventType, err)
		return
	}

	switch e := domainEvent.(type) {
	case *event.BalanceCreatedEvent:
		p.log.Infof("Проекция: обработано событие BalanceCreated для пользователя %s", e.UserID)
		// Создаем запись в read-модели баланса
		err := p.balanceViewRepo.CreateBalanceView(context.Background(), e.UserID, big.NewFloat(0))
		if err != nil {
			p.log.Errorf("Ошибка создания BalanceView: %v", err)
			return
		}
		// Добавляем запись в историю
		err = p.balanceHistoryRepo.AddEntry(context.Background(), e.UserID, "CREATE", big.NewFloat(0), e.Timestamp)
		if err != nil {
			p.log.Errorf("Ошибка добавления записи в историю: %v", err)
		}
	case *event.BalanceCreditedEvent:
		p.log.Infof("Проекция: обработано событие BalanceCredited для пользователя %s на сумму %s", e.UserID, e.Amount.String())
		// Обновляем текущий баланс
		currentView, err := p.balanceViewRepo.GetBalanceView(context.Background(), e.UserID)
		if err != nil {
			p.log.Errorf("Ошибка получения BalanceView: %v", err)
			return
		}
		newBalance := new(big.Float).Add(currentView.Balance, e.Amount)
		err = p.balanceViewRepo.UpdateBalanceView(context.Background(), e.UserID, newBalance)
		if err != nil {
			p.log.Errorf("Ошибка обновления BalanceView: %v", err)
			return
		}
		// Запись в историю
		err = p.balanceHistoryRepo.AddEntry(context.Background(), e.UserID, "CREDIT", e.Amount, e.Timestamp)
		if err != nil {
			p.log.Errorf("Ошибка добавления записи в историю: %v", err)
		}
	case *event.BalanceDebitedEvent:
		p.log.Infof("Проекция: обработано событие BalanceDebited для пользователя %s на сумму %s", e.UserID, e.Amount.String())
		currentView, err := p.balanceViewRepo.GetBalanceView(context.Background(), e.UserID)
		if err != nil {
			p.log.Errorf("Ошибка получения BalanceView: %v", err)
			return
		}
		newBalance := new(big.Float).Sub(currentView.Balance, e.Amount)
		err = p.balanceViewRepo.UpdateBalanceView(context.Background(), e.UserID, newBalance)
		if err != nil {
			p.log.Errorf("Ошибка обновления BalanceView: %v", err)
			return
		}
		err = p.balanceHistoryRepo.AddEntry(context.Background(), e.UserID, "DEBIT", e.Amount, e.Timestamp)
		if err != nil {
			p.log.Errorf("Ошибка добавления записи в историю: %v", err)
		}
	}
}

func isOurEvent(eventType string) bool {
	switch eventType {
	case "BalanceCreated", "BalanceCredited", "BalanceDebited":
		return true
	default:
		return false
	}
}
