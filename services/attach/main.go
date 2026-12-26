package main

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/jackc/pgx/v5/pgxpool"
)

type authorization struct {
	token string
	until time.Time
}

type server struct {
	metrics metrics
	db      *pgxpool.Pool
	key     ed25519.PublicKey
	hold    int
	skew    time.Duration
	cached  atomic.Pointer[authorization]
}

func publicKey(kid string) ed25519.PublicKey {
	var doc struct {
		Keys []struct{ Kid, Kty, Crv, Alg, X string }
	}
	data, err := os.ReadFile("/run/secrets/jwks.json")
	if err != nil || json.Unmarshal(data, &doc) != nil {
		panic("cannot read JWKS")
	}
	for _, k := range doc.Keys {
		if k.Kid == kid && k.Kty == "OKP" && k.Crv == "Ed25519" && (k.Alg == "" || k.Alg == "EdDSA") {
			key, err := base64.RawURLEncoding.DecodeString(k.X)
			if err == nil && len(key) == ed25519.PublicKeySize {
				return ed25519.PublicKey(key)
			}
		}
	}
	panic("missing checkout verification key")
}

func (s *server) authorized(header string) bool {
	token, ok := strings.CutPrefix(header, "Bearer ")
	if !ok || len(token) > 4096 {
		return false
	}
	if hit := s.cached.Load(); hit != nil && hit.token == token && time.Now().Before(hit.until) {
		return true
	}
	claims := new(jwt.RegisteredClaims)
	parsed, err := jwt.ParseWithClaims(token, claims, func(*jwt.Token) (any, error) { return s.key, nil },
		jwt.WithValidMethods([]string{"EdDSA"}), jwt.WithAudience("inventory"), jwt.WithIssuer("checkout"),
		jwt.WithExpirationRequired(), jwt.WithIssuedAt(), jwt.WithLeeway(s.skew))
	if err != nil || !parsed.Valid || parsed.Header["kid"] != "checkout" || claims.IssuedAt == nil {
		return false
	}
	s.cached.Store(&authorization{token, claims.ExpiresAt.Add(s.skew)})
	return true
}

const attachSQL = `
SELECT outcome, to_jsonb(r) - 'outcome' ||
 jsonb_build_object('amount_paise', qty * unit_price_paise)
FROM inventory.attach_reservation($1,$2,$3,make_interval(secs => $4)) r`

type metrics struct {
	requests, failures, nanos atomic.Uint64
	prefix                    string
}

func (m *metrics) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "%s_requests_total %d\n%[1]s_failures_total %[3]d\n%[1]s_duration_seconds_sum %[4]f\n", m.prefix,
		m.requests.Load(), m.failures.Load(), float64(m.nanos.Load())/1e9)
}

func (s *server) attach(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() {
		s.metrics.requests.Add(1)
		s.metrics.nanos.Add(uint64(time.Since(start)))
	}()
	if !s.authorized(r.Header.Get("Authorization")) {
		http.Error(w, "Unauthorized", 401)
		return
	}
	var body struct {
		Order *uuid.UUID `json:"order_id"`
		User  *uuid.UUID `json:"user_id"`
	}
	id, err := uuid.Parse(r.PathValue("id"))
	raw, readErr := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	if err != nil || readErr != nil || json.Unmarshal(raw, &body) != nil || body.Order == nil || body.User == nil {
		http.Error(w, "Invalid reservation", 422)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 150*time.Millisecond)
	conn, err := s.db.Acquire(ctx)
	cancel()
	if err != nil {
		w.Header().Set("Retry-After", "1")
		s.metrics.failures.Add(1)
		http.Error(w, "Overloaded", 429)
		return
	}
	defer conn.Release()
	ctx, cancel = context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	var outcome string
	var response []byte
	err = conn.QueryRow(ctx, attachSQL, id, *body.Order, *body.User, float64(s.hold)).Scan(&outcome, &response)
	if err != nil {
		s.metrics.failures.Add(1)
		slog.Error("attach failed", "correlation_id", r.Header.Get("X-Correlation-ID"))
		w.Header().Set("Retry-After", "1")
		http.Error(w, "Database unavailable", 503)
		return
	}
	switch outcome {
	case "NOT_FOUND":
		http.Error(w, "Unknown reservation", 404)
		return
	case "NOT_ACTIVE":
		http.Error(w, "Inactive reservation", 409)
		return
	case "ALREADY_ATTACHED":
		w.Header().Set("Idempotent-Replayed", "true")
	case "ATTACHED":
	default:
		s.metrics.failures.Add(1)
		http.Error(w, "Unknown outcome", 500)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(response)
}

func seconds(name string) int {
	n, err := strconv.Atoi(os.Getenv(name))
	if err != nil || n < 0 {
		panic("invalid " + name)
	}
	return n
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "health" {
		resp, err := http.Get("http://127.0.0.1:8000/readyz")
		if err != nil || resp.StatusCode != 200 {
			os.Exit(1)
		}
		resp.Body.Close()
		return
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	cfg, err := pgxpool.ParseConfig(os.Getenv("DATABASE_URL"))
	if err != nil {
		panic("invalid database config")
	}
	checkoutMode := os.Getenv("ROLE") == "checkout"
	cfg.MaxConns = 16
	cfg.ConnConfig.RuntimeParams["application_name"] = "inventory-attach"
	if checkoutMode {
		cfg.MaxConns = 32
		cfg.ConnConfig.RuntimeParams["application_name"] = "checkout-ingress"
	}
	db, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		panic("database pool unavailable")
	}
	defer db.Close()
	s := server{key: publicKey("checkout"), hold: seconds("PAYMENT_WINDOW_S") + seconds("RESERVATION_GRACE_S"), skew: time.Duration(seconds("JWT_LEEWAY_S")) * time.Second}
	mux := http.NewServeMux()
	s.metrics.prefix = "inventory_attach"
	if checkoutMode {
		mux.HandleFunc("POST /api/checkout", newCheckout(db, &s.metrics))
		s.metrics.prefix = "checkout_ingress"
	} else {
		s.db = db
		mux.HandleFunc("POST /internal/reservations/attach", s.attachMany)
		mux.HandleFunc("POST /internal/reservations/{id}/attach", s.attach)
	}
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if db.Ping(r.Context()) != nil {
			w.WriteHeader(503)
		}
	})
	srv := http.Server{Addr: ":8000", Handler: mux, ReadTimeout: 3 * time.Second, WriteTimeout: 13 * time.Second, IdleTimeout: 60 * time.Second}
	go func() {
		monitor := http.Server{Addr: ":9000", Handler: http.HandlerFunc(s.metrics.serve), ReadHeaderTimeout: 3 * time.Second}
		panic(monitor.ListenAndServe())
	}()
	panic(srv.ListenAndServe())
}
