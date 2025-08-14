package app

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"strconv"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
	"orders-demo/internal/cache"
	"orders-demo/internal/db"
	kfk "orders-demo/internal/kafka"
	"orders-demo/internal/model"
)

type App struct {
	Addr  string
	Repo  *db.Repo
	Cache *cache.Cache
}

func mustEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func (a *App) Serve() error {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /order/{id}", a.handleGetOrder)
	mux.Handle("/", http.FileServer(http.Dir("web")))
	return http.ListenAndServe(a.Addr, cors(mux))
}

func (a *App) handleGetOrder(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		http.Error(w, "missing id", 400)
		return
	}
	if o, ok := a.Cache.Get(id); ok {
		writeJSON(w, o)
		return
	}
	o, ok, err := a.Repo.GetOrder(r.Context(), id)
	if err != nil {
		http.Error(w, "db error", 500)
		return
	}
	if !ok {
		http.Error(w, "not found", 404)
		return
	}
	a.Cache.Set(o)
	writeJSON(w, o)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		if r.Method == http.MethodOptions {
			return
		}
		next.ServeHTTP(w, r)
	})
}

func Run(ctx context.Context) error {
	_ = godotenv.Load()

	addr := mustEnv("HTTP_ADDR", ":8081")
	dsn := mustEnv("DB_DSN", "")
	brk := mustEnv("KAFKA_BROKERS", "localhost:9092")
	topic := mustEnv("KAFKA_TOPIC", "orders")
	group := mustEnv("KAFKA_GROUP", "orders-consumer")
	limit, _ := strconv.Atoi(mustEnv("CACHE_WARM_LIMIT", "10000"))

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()

	repo := &db.Repo{Pool: pool}
	c := cache.New()

	if recent, err := repo.LoadRecent(ctx, limit); err == nil {
		for _, o := range recent {
			c.Set(o)
		}
		log.Printf("cache warm: %d", len(recent))
	}

	reader := kfk.NewReader(brk, topic, group)
	defer reader.Close()

	h := &kfk.Handler{Reader: reader, Repo: repo, OnSet: func(o model.Order) { c.Set(o) }}
	go func() {
		if err := h.Run(ctx); err != nil {
			log.Printf("kafka stopped: %v", err)
		}
	}()

	app := &App{Addr: addr, Repo: repo, Cache: c}
	return app.Serve()
}
