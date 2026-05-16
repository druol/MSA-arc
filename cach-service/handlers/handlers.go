package handlers

import (
	"encoding/json"

	"msa/cache-service/cache"
	"msa/cache-service/metrics"
	"net/http"

	"github.com/gorilla/mux"
	"github.com/sirupsen/logrus"
)

type Handler struct {
	cache *cache.Cache
	log   *logrus.Entry
}

func NewHandler(c *cache.Cache, log *logrus.Logger) *Handler {
	return &Handler{
		cache: c,
		log:   log.WithField("component", "handler"),
	}
}

// GetBalance пытается получить баланс из кэша, иначе идёт в balance-service
func (h *Handler) GetBalance(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	userID := vars["userId"]
	if userID == "" {
		http.Error(w, "userId обязателен", http.StatusBadRequest)
		return
	}

	metrics.RequestsTotal.Inc()

	// Проверяем кэш
	if cached, found := h.cache.Get(userID); found {
		metrics.CacheHits.Inc()
		h.log.Infof("Кэш HIT для пользователя %s", userID)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(cached)
		return
	}

	metrics.CacheMisses.Inc()
	h.log.Infof("Кэш MISS для пользователя %s, запрашиваем balance-service", userID)

	// Запрос к balance-service (локально, порт 8081)
	resp, err := http.Get("http://localhost:8081/balances/" + userID)
	if err != nil {
		metrics.ErrorsTotal.Inc()
		h.log.Errorf("Ошибка запроса к balance-service: %v", err)
		http.Error(w, "сервис баланса недоступен", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		metrics.ErrorsTotal.Inc()
		h.log.Errorf("balance-service вернул статус %d", resp.StatusCode)
		http.Error(w, "баланс не найден", resp.StatusCode)
		return
	}

	var balanceData interface{}
	if err := json.NewDecoder(resp.Body).Decode(&balanceData); err != nil {
		metrics.ErrorsTotal.Inc()
		h.log.Errorf("Ошибка декодирования ответа от balance-service: %v", err)
		http.Error(w, "ошибка данных", http.StatusInternalServerError)
		return
	}

	// Сохраняем в кэш
	h.cache.Set(userID, balanceData)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(balanceData)
}
