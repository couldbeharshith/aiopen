package main

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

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
	panic("missing identity verification key")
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
	mux := http.NewServeMux()
	var m metrics
	if checkoutMode {
		m.prefix = "checkout_ingress"
		m.post(mux, "checkout", "/api/checkout", newCheckout(db))
	} else {
		m.prefix = "inventory_attach"
		m.post(mux, "inventory", "/api/cart/reserve", newReserve(db, &m))
	}
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if db.Ping(r.Context()) != nil {
			w.WriteHeader(503)
		}
	})
	srv := http.Server{Addr: ":8000", Handler: mux, ReadTimeout: 3 * time.Second, WriteTimeout: 13 * time.Second, IdleTimeout: 60 * time.Second}
	if os.Getenv("GATEWAY_SOCKET") == "true" {
		// Each role owns a private volume. A restart can leave its old socket behind.
		const path = "/run/blinkut/http.sock"
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			panic(err)
		}
		listener, err := net.Listen("unix", path)
		if err != nil {
			panic(err)
		}
		go func() { panic(srv.Serve(listener)) }()
	}
	go func() {
		monitor := http.Server{Addr: ":9000", Handler: http.HandlerFunc(m.serve), ReadHeaderTimeout: 3 * time.Second}
		panic(monitor.ListenAndServe())
	}()
	panic(srv.ListenAndServe())
}
