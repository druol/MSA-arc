package api

import (
	"encoding/json"
	"time"

	"lab_5/1/aggregate"
	"lab_5/1/command"
	"lab_5/1/metrics"
	"lab_5/1/repository"
	"net/http"

	"github.com/gorilla/mux"
	"github.com/sirupsen/logrus"
)

type CommandHandler struct {
	agg *aggregate.BalanceAggregate
	log *logrus.Entry
}

func NewCommandHandler(agg *aggregate.BalanceAggregate, log *logrus.Logger) *CommandHandler {
	return &CommandHandler{
		agg: agg,
		log: log.WithField("component", "command_handler"),
	}
}

// Вспомогательная функция для измерения времени
func trackDuration(handlerName string, start time.Time) {
	duration := time.Since(start).Seconds()
	metrics.CommandDuration.WithLabelValues(handlerName).Observe(duration)
}

func (h *CommandHandler) CreateBalance(w http.ResponseWriter, r *http.Request) {
	// Инкремент счётчика команд
	metrics.CommandsTotal.WithLabelValues("create").Inc()
	defer trackDuration("create", time.Now())

	vars := mux.Vars(r)
	userID := vars["userId"]
	if userID == "" {
		http.Error(w, "не указан userId", http.StatusBadRequest)
		return
	}

	cmd := command.CreateBalanceCommand{UserID: userID}
	if err := h.agg.HandleCreateBalance(r.Context(), cmd); err != nil {
		metrics.ErrorsTotal.Inc()
		h.log.Errorf("Ошибка создания баланса: %v", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(map[string]string{"status": "created"})
}

func (h *CommandHandler) CreditBalance(w http.ResponseWriter, r *http.Request) {
	metrics.CommandsTotal.WithLabelValues("credit").Inc()
	defer trackDuration("credit", time.Now())

	vars := mux.Vars(r)
	userID := vars["userId"]

	var cmd command.CreditBalanceCommand
	if err := json.NewDecoder(r.Body).Decode(&cmd); err != nil {
		http.Error(w, "некорректный JSON в теле запроса", http.StatusBadRequest)
		return
	}
	cmd.UserID = userID

	if err := h.agg.HandleCreditBalance(r.Context(), cmd); err != nil {
		metrics.ErrorsTotal.Inc()
		h.log.Errorf("Ошибка пополнения баланса: %v", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "credited"})
}

func (h *CommandHandler) DebitBalance(w http.ResponseWriter, r *http.Request) {
	metrics.CommandsTotal.WithLabelValues("debit").Inc()
	defer trackDuration("debit", time.Now())

	vars := mux.Vars(r)
	userID := vars["userId"]

	var cmd command.DebitBalanceCommand
	if err := json.NewDecoder(r.Body).Decode(&cmd); err != nil {
		http.Error(w, "некорректный JSON в теле запроса", http.StatusBadRequest)
		return
	}
	cmd.UserID = userID

	if err := h.agg.HandleDebitBalance(r.Context(), cmd); err != nil {
		metrics.ErrorsTotal.Inc()
		h.log.Errorf("Ошибка списания средств: %v", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "debited"})
}

type QueryHandler struct {
	viewRepo    *repository.BalanceViewRepository
	historyRepo *repository.BalanceHistoryRepository
	log         *logrus.Entry
}

func NewQueryHandler(viewRepo *repository.BalanceViewRepository, historyRepo *repository.BalanceHistoryRepository, log *logrus.Logger) *QueryHandler {
	return &QueryHandler{
		viewRepo:    viewRepo,
		historyRepo: historyRepo,
		log:         log.WithField("component", "query_handler"),
	}
}

func (h *QueryHandler) GetBalance(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	userID := vars["userId"]

	balanceView, err := h.viewRepo.GetBalanceView(r.Context(), userID)
	if err != nil {
		h.log.Errorf("Ошибка получения баланса: %v", err)
		http.Error(w, "баланс не найден", http.StatusNotFound)
		return
	}
	json.NewEncoder(w).Encode(balanceView)
}

func (h *QueryHandler) GetHistory(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	userID := vars["userId"]

	history, err := h.historyRepo.GetAllHistory(r.Context(), userID)
	if err != nil {
		h.log.Errorf("Ошибка получения истории: %v", err)
		http.Error(w, "ошибка получения истории", http.StatusInternalServerError)
		return
	}
	json.NewEncoder(w).Encode(history)
}
