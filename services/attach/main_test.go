package main

import (
	"crypto/ed25519"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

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
	c := checkout{identity: pub}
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
