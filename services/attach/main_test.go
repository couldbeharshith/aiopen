package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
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

func TestProblemBytesUnchanged(t *testing.T) {
	for _, status := range []int{401, 409, 422, 429, 503} {
		cid := "cid-<&>\"é"
		var old, now bytes.Buffer
		json.NewEncoder(&old).Encode(map[string]any{"status": status, "code": "SOLD_OUT", "title": http.StatusText(status), "correlation_id": cid})
		json.NewEncoder(&now).Encode(problem{"SOLD_OUT", cid, status, http.StatusText(status)})
		if old.String() != now.String() {
			t.Fatalf("%s != %s", now.String(), old.String())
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

func TestCheckoutDeadlineWhileQueued(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := make(writer, 1)
	done := make(chan error, 1)
	go func() { done <- w.submit(ctx, nil) }()
	job := <-w
	cancel()
	select {
	case err := <-done:
		if err != context.Canceled || job.ctx.Err() == nil {
			t.Fatal("queued checkout outlived the request")
		}
	case <-time.After(time.Second):
		t.Fatal("handler waited for a late database result")
	}
	job.done <- nil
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
