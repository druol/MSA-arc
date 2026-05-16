package command

import (
	"encoding/json"
	"fmt"
	"math/big"
)

// CreateBalanceCommand - команда на создание нового баланса для пользователя
type CreateBalanceCommand struct {
	UserID string `json:"user_id"`
}

// CreditBalanceCommand - команда на пополнение баланса
type CreditBalanceCommand struct {
	UserID string     `json:"user_id"`
	Amount *big.Float `json:"amount"`
}

// DebitBalanceCommand - команда на списание средств
type DebitBalanceCommand struct {
	UserID string     `json:"user_id"`
	Amount *big.Float `json:"amount"`
}

// MarshalJSON для big.Float, чтобы корректно сериализовать в JSON
func (c *CreditBalanceCommand) UnmarshalJSON(data []byte) error {
	type Alias CreditBalanceCommand
	aux := &struct {
		Amount string `json:"amount"`
		*Alias
	}{
		Alias: (*Alias)(c),
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	c.Amount = new(big.Float)
	if aux.Amount != "" {
		if _, ok := c.Amount.SetString(aux.Amount); !ok {
			return fmt.Errorf("некорректное значение amount: %s", aux.Amount)
		}
	}
	return nil
}

func (d *DebitBalanceCommand) UnmarshalJSON(data []byte) error {
	type Alias DebitBalanceCommand
	aux := &struct {
		Amount string `json:"amount"`
		*Alias
	}{
		Alias: (*Alias)(d),
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	d.Amount = new(big.Float)
	if aux.Amount != "" {
		if _, ok := d.Amount.SetString(aux.Amount); !ok {
			return fmt.Errorf("некорректное значение amount: %s", aux.Amount)
		}
	}
	return nil
}
