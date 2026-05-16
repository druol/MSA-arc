package repository

import (
	"context"
	"math/big"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"
)

type BalanceView struct {
	UserID  string
	Balance *big.Float
}

type BalanceHistoryEntry struct {
	ID        int64
	UserID    string
	Type      string
	Amount    *big.Float
	Timestamp time.Time
}

type BalanceViewRepository struct {
	pool *pgxpool.Pool
	log  *logrus.Entry
}

func NewBalanceViewRepository(pool *pgxpool.Pool) *BalanceViewRepository {
	return &BalanceViewRepository{
		pool: pool,
		log:  logrus.WithField("repository", "BalanceView"),
	}
}

func (r *BalanceViewRepository) CreateBalanceView(ctx context.Context, userID string, balance *big.Float) error {
	_, err := r.pool.Exec(ctx, "INSERT INTO balance_view (user_id, balance) VALUES ($1, $2) ON CONFLICT (user_id) DO NOTHING", userID, balance.String())
	if err != nil {
		r.log.Errorf("Ошибка вставки BalanceView: %v", err)
	}
	return err
}

func (r *BalanceViewRepository) GetBalanceView(ctx context.Context, userID string) (*BalanceView, error) {
	var balanceStr string
	err := r.pool.QueryRow(ctx, "SELECT balance FROM balance_view WHERE user_id = $1", userID).Scan(&balanceStr)
	if err != nil {
		r.log.Errorf("Ошибка получения BalanceView: %v", err)
		return nil, err
	}
	balance := new(big.Float)
	if _, ok := balance.SetString(balanceStr); !ok {
		r.log.Errorf("Некорректное значение баланса в БД: %s", balanceStr)
		return nil, err
	}
	return &BalanceView{UserID: userID, Balance: balance}, nil
}

func (r *BalanceViewRepository) UpdateBalanceView(ctx context.Context, userID string, balance *big.Float) error {
	_, err := r.pool.Exec(ctx, "UPDATE balance_view SET balance = $1 WHERE user_id = $2", balance.String(), userID)
	if err != nil {
		r.log.Errorf("Ошибка обновления BalanceView: %v", err)
	}
	return err
}

type BalanceHistoryRepository struct {
	pool *pgxpool.Pool
	log  *logrus.Entry
}

func NewBalanceHistoryRepository(pool *pgxpool.Pool) *BalanceHistoryRepository {
	return &BalanceHistoryRepository{
		pool: pool,
		log:  logrus.WithField("repository", "BalanceHistory"),
	}
}

func (r *BalanceHistoryRepository) AddEntry(ctx context.Context, userID, entryType string, amount *big.Float, timestamp time.Time) error {
	_, err := r.pool.Exec(ctx,
		"INSERT INTO balance_history (user_id, type, amount, timestamp) VALUES ($1, $2, $3, $4)",
		userID, entryType, amount.String(), timestamp,
	)
	if err != nil {
		r.log.Errorf("Ошибка вставки записи в историю: %v", err)
	}
	return err
}

func (r *BalanceHistoryRepository) GetAllHistory(ctx context.Context, userID string) ([]BalanceHistoryEntry, error) {
	rows, err := r.pool.Query(ctx,
		"SELECT id, user_id, type, amount, timestamp FROM balance_history WHERE user_id = $1 ORDER BY timestamp",
		userID,
	)
	if err != nil {
		r.log.Errorf("Ошибка получения истории: %v", err)
		return nil, err
	}
	defer rows.Close()

	var entries []BalanceHistoryEntry
	for rows.Next() {
		var entry BalanceHistoryEntry
		var amountStr string
		if err := rows.Scan(&entry.ID, &entry.UserID, &entry.Type, &amountStr, &entry.Timestamp); err != nil {
			r.log.Errorf("Ошибка сканирования записи истории: %v", err)
			continue
		}
		entry.Amount = new(big.Float)
		if _, ok := entry.Amount.SetString(amountStr); !ok {
			r.log.Errorf("Некорректное значение amount в истории: %s", amountStr)
			continue
		}
		entries = append(entries, entry)
	}
	return entries, nil
}
