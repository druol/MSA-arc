package event

import (
	"encoding/json"
	"fmt"
	"math/big"
	"time"
)

// BalanceCreatedEvent - событие о создании баланса
type BalanceCreatedEvent struct {
	UserID    string    `json:"user_id"`
	Timestamp time.Time `json:"timestamp"`
}

// BalanceCreditedEvent - событие о пополнении баланса
type BalanceCreditedEvent struct {
	UserID    string     `json:"user_id"`
	Amount    *big.Float `json:"amount"`
	Timestamp time.Time  `json:"timestamp"`
}

// BalanceDebitedEvent - событие о списании средств
type BalanceDebitedEvent struct {
	UserID    string     `json:"user_id"`
	Amount    *big.Float `json:"amount"`
	Timestamp time.Time  `json:"timestamp"`
}

// Вспомогательные типы для сериализации/десериализации big.Float в JSON
type creditedEventJSON struct {
	UserID    string    `json:"user_id"`
	Amount    string    `json:"amount"`
	Timestamp time.Time `json:"timestamp"`
}

func (e *BalanceCreditedEvent) MarshalJSON() ([]byte, error) {
	return json.Marshal(creditedEventJSON{
		UserID:    e.UserID,
		Amount:    e.Amount.String(),
		Timestamp: e.Timestamp,
	})
}

func (e *BalanceCreditedEvent) UnmarshalJSON(data []byte) error {
	var aux creditedEventJSON
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	e.UserID = aux.UserID
	e.Timestamp = aux.Timestamp
	e.Amount = new(big.Float)
	if aux.Amount != "" {
		if _, ok := e.Amount.SetString(aux.Amount); !ok {
			return fmt.Errorf("некорректное значение amount: %s", aux.Amount)
		}
	}
	return nil
}

type debitedEventJSON struct {
	UserID    string    `json:"user_id"`
	Amount    string    `json:"amount"`
	Timestamp time.Time `json:"timestamp"`
}

func (e *BalanceDebitedEvent) MarshalJSON() ([]byte, error) {
	return json.Marshal(debitedEventJSON{
		UserID:    e.UserID,
		Amount:    e.Amount.String(),
		Timestamp: e.Timestamp,
	})
}

func (e *BalanceDebitedEvent) UnmarshalJSON(data []byte) error {
	var aux debitedEventJSON
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	e.UserID = aux.UserID
	e.Timestamp = aux.Timestamp
	e.Amount = new(big.Float)
	if aux.Amount != "" {
		if _, ok := e.Amount.SetString(aux.Amount); !ok {
			return fmt.Errorf("некорректное значение amount: %s", aux.Amount)
		}
	}
	return nil
}
