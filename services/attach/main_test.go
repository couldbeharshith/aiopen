package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

func TestOrderIDCutover(t *testing.T) {
	old := uuid.MustParse("01a2b400-c8bf-7fff-bfff-ffffffffffff")
	if orderIDFor(old) != uuid.NewSHA1(namespace, []byte(old.String())) {
		t.Fatal("legacy retry changed order")
	}
	id := uuid.MustParse("01a2b400-c8c0-7abc-9abc-000000000012")
	if orderIDFor(id).String() != "01a2b400-c8c0-8abc-9abc-000000000012" {
		t.Fatal("ordered mapping changed")
	}
}

func TestServiceToken(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	s := server{key: pub}
	sign := func(aud string, expiry time.Time) string {
		token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.RegisteredClaims{
			Issuer: "checkout", Audience: jwt.ClaimStrings{aud}, IssuedAt: jwt.NewNumericDate(time.Now()), ExpiresAt: jwt.NewNumericDate(expiry),
		})
		token.Header["kid"] = "checkout"
		raw, err := token.SignedString(priv)
		if err != nil {
			t.Fatal(err)
		}
		return "Bearer " + raw
	}
	future := time.Now().Add(time.Minute)
	valid := sign("inventory", future)
	if !s.authorized(valid) || !s.authorized(valid) {
		t.Fatal("valid checkout token rejected")
	}
	for _, h := range []string{"", valid + "x", sign("payments", future), sign("inventory", time.Now().Add(-time.Minute))} {
		if s.authorized(h) {
			t.Fatal("invalid token accepted")
		}
	}
}

func TestCheckoutCaller(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	c := admission{identity: pub}
	const user = "83af227c-7c2c-41b0-ac36-dbe870bdd421"
	for _, aud := range []string{"blinkut-api", "inventory"} {
		token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{"sub": user, "iss": "blinkut-identity", "name": "buyer", "aud": aud, "iat": time.Now().Unix(), "exp": time.Now().Add(time.Minute).Unix()})
		raw, err := token.SignedString(priv)
		if err != nil {
			t.Fatal(err)
		}
		id, err := c.caller("Bearer " + raw)
		if aud == "blinkut-api" && (err != nil || id.String() != user) {
			t.Fatal("buyer rejected")
		}
		if aud != "blinkut-api" && err == nil {
			t.Fatal("wrong audience accepted")
		}
	}
}

func TestBatchRetryPreservesBindingsAndOrder(t *testing.T) {
	bodies := make(chan []byte, 2)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		bodies <- body
		if len(bodies) == 1 {
			w.WriteHeader(503)
			return
		}
		json.NewEncoder(w).Encode([]result{{Status: 409}, {Status: 200, details: details{Qty: 3}}})
	}))
	defer provider.Close()
	t.Setenv("INVENTORY_INTERNAL_URL", provider.URL)
	c := checkout{http: provider.Client(), serviceToken: "test", refresh: time.Now().Add(time.Minute)}
	first, second := make(chan result, 1), make(chan result, 1)
	q := make(chan request, 2)
	q <- request{attachment{Correlation: "first"}, first}
	q <- request{attachment{Correlation: "second"}, second}
	close(q)
	c.group(q)
	if len(bodies) != 2 || !bytes.Equal(<-bodies, <-bodies) {
		t.Fatal("retry changed the batch")
	}
	if (<-first).Status != 409 || (<-second).Qty != 3 {
		t.Fatal("result mapped to wrong request")
	}
}

func TestCancelledWriterSkipsQueue(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := make(writer, 1)
	done := make(chan error, 1)
	go func() { done <- w.submit(ctx, nil) }()
	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatal(err)
		}
	case job := <-w:
		job.done <- nil
		t.Fatal("cancelled request reached the database queue")
	}
}

func TestCheckoutMetrics(t *testing.T) {
	m := metrics{prefix: "checkout_ingress"}
	mux := http.NewServeMux()
	m.post(mux, "checkout", "/api/checkout", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(429) })
	mux.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/api/checkout", nil))
	rec := httptest.NewRecorder()
	m.serve(rec, nil)
	for _, line := range []string{
		`http_requests_total{service="checkout",route="/api/checkout",method="POST",status="429"} 1`,
		`http_request_duration_seconds_bucket{service="checkout",route="/api/checkout",method="POST",status="429",le="+Inf"} 1`,
		"checkout_ingress_failures_total 0",
	} {
		if !bytes.Contains(rec.Body.Bytes(), []byte(line)) {
			t.Errorf("missing %s", line)
		}
	}
}
