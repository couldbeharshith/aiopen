package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

var namespace = uuid.NewSHA1(uuid.NameSpaceURL, []byte("urn:blinkut:order"))

// Match common.events.order_id_for. Older holds must replay their original UUIDv5.
var orderedFrom = uuid.MustParse("01a2b400-c8c0-7000-8000-000000000000")

func orderIDFor(id uuid.UUID) uuid.UUID {
	if id.Version() != 7 || id.Variant() != uuid.RFC4122 || bytes.Compare(id[:], orderedFrom[:]) < 0 {
		return uuid.NewSHA1(namespace, []byte(id.String()))
	}
	id[6] = 0x80 | (id[6] & 0x0f)
	return id
}

type order struct {
	ID          uuid.UUID `json:"id"`
	Reservation uuid.UUID `json:"reservation_id"`
	Status      string    `json:"status"`
	Amount      int64     `json:"amount_paise"`
}
// Fields follow the sorted key order of the former map so response bytes are unchanged.
type problem struct {
	Code          string `json:"code"`
	CorrelationID string `json:"correlation_id"`
	Status        int    `json:"status"`
	Title         string `json:"title"`
}
type claims struct {
	jwt.RegisteredClaims
	Name string `json:"name"`
}
type verifiedBuyer struct {
	digest  [32]byte
	id      uuid.UUID
	expires time.Time
}
type admission struct {
	buyers   [1 << 16]atomic.Pointer[verifiedBuyer]
	cache    *redis.Client
	rate     *redis.Script
	limits   []any
	slots    chan struct{}
	identity ed25519.PublicKey
	skew     time.Duration
}
type checkout struct {
	*admission
	writers       writers
	window, grace int
}

func newAdmission(script string) *admission {
	opts, err := redis.ParseURL(os.Getenv("REDIS_URL"))
	if err != nil {
		panic("invalid Redis configuration")
	}
	opts.MaxRetries = -1
	opts.ReadTimeout = 200 * time.Millisecond
	return &admission{cache: redis.NewClient(opts), rate: redis.NewScript(script),
		limits: []any{seconds("RATE_LIMIT_IP_RPS"), seconds("RATE_LIMIT_IP_BURST"), seconds("RATE_LIMIT_USER_RPS"), seconds("RATE_LIMIT_USER_BURST")},
		slots:  make(chan struct{}, seconds("MAX_IN_FLIGHT")), identity: publicKey("blinkut-identity"),
		skew: time.Duration(seconds("JWT_LEEWAY_S")) * time.Second}
}

func newCheckout(db *pgxpool.Pool) http.HandlerFunc {
	c := &checkout{admission: newAdmission(rateLua), writers: newWriters(db),
		window: seconds("PAYMENT_WINDOW_S"), grace: seconds("RESERVATION_GRACE_S")}
	return c.handle
}

func (c *admission) caller(header string) (uuid.UUID, error) {
	raw, ok := strings.CutPrefix(header, "Bearer ")
	if !ok || len(raw) > 4096 {
		return uuid.Nil, errors.New("missing token")
	}
	digest := sha256.Sum256([]byte(raw))
	slot := &c.buyers[uint16(digest[0])<<8|uint16(digest[1])]
	if hit := slot.Load(); hit != nil && hit.digest == digest && time.Now().Before(hit.expires) {
		return hit.id, nil
	}
	var cl claims
	_, err := jwt.ParseWithClaims(raw, &cl, func(*jwt.Token) (any, error) { return c.identity, nil }, jwt.WithValidMethods([]string{"EdDSA"}), jwt.WithIssuer("blinkut-identity"), jwt.WithAudience("blinkut-api"), jwt.WithIssuedAt(), jwt.WithExpirationRequired(), jwt.WithLeeway(c.skew))
	if err != nil || cl.IssuedAt == nil || cl.Name == "" {
		return uuid.Nil, errors.New("invalid claims")
	}
	id, err := uuid.Parse(cl.Subject)
	if err == nil {
		slot.Store(&verifiedBuyer{digest, id, cl.ExpiresAt.Time})
	}
	return id, err
}

const placeSQL = "SELECT * FROM checkout.place_order($1,$2,$3,$4,$5,$6,$7)"

func (c *checkout) handle(w http.ResponseWriter, r *http.Request) {
	cid := r.Header.Get("X-Correlation-ID")
	if cid == "" || len(cid) > 128 {
		cid = uuid.NewString()
	}
	w.Header().Set("X-Correlation-ID", cid)
	fail := func(status int, code string) {
		slog.Warn("checkout failed", "service", "checkout", "route", "/api/checkout", "status", status, "code", code, "correlation_id", cid)
		if status >= 429 {
			w.Header().Set("Retry-After", "1")
		}
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(problem{code, cid, status, http.StatusText(status)})
	}
	select {
	case c.slots <- struct{}{}:
		defer func() { <-c.slots }()
	default:
		fail(429, "OVERLOADED")
		return
	}
	user, err := c.caller(r.Header.Get("Authorization"))
	if err != nil {
		fail(401, "UNAUTHENTICATED")
		return
	}
	key := r.Header.Get("Idempotency-Key")
	var input struct {
		Reservation *uuid.UUID `json:"reservation_id"`
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	if err != nil || json.Unmarshal(raw, &input) != nil || input.Reservation == nil || len(r.Header.Values("Idempotency-Key")) != 1 || len(key) < 1 || len(key) > 255 || strings.IndexFunc(key, func(r rune) bool { return r < 33 || r > 126 }) >= 0 {
		fail(422, "VALIDATION_FAILED")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 7*time.Second)
	defer cancel()
	keys := []string{"ip:/api/checkout:" + r.Header.Get("X-Real-IP"), "user:/api/checkout:" + user.String()}
	wait, err := c.rate.Run(ctx, c.cache, keys, c.limits...).Int()
	if err != nil {
		fail(503, "ADMISSION_UNAVAILABLE")
		return
	}
	if wait > 0 {
		fail(429, "RATE_LIMITED")
		return
	}
	o := order{Reservation: *input.Reservation, ID: orderIDFor(*input.Reservation)}
	var outcome string
	// A buyer always uses one lane. The database also arbitrates retries across replicas.
	err = c.writers[user[15]%lanes].submit(ctx, func(b *pgx.Batch) {
		b.Queue(placeSQL, user, key, o.Reservation, o.ID, cid, c.window, c.grace).
			QueryRow(func(row pgx.Row) error { return row.Scan(&outcome, &o.Status, &o.Amount) })
	})
	if err != nil {
		fail(503, "DATABASE_UNAVAILABLE")
		return
	}
	switch outcome {
	case "KEY_REUSED":
		fail(422, "IDEMPOTENCY_KEY_REUSED")
		return
	case "NOT_FOUND":
		fail(404, "NOT_FOUND")
		return
	case "NOT_ACTIVE":
		fail(409, "RESERVATION_NOT_ACTIVE")
		return
	case "CREATED":
	case "REPLAY":
		w.Header().Set("Idempotent-Replayed", "true")
	default:
		fail(503, "ORDER_UNAVAILABLE")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(201)
	json.NewEncoder(w).Encode(o)
}

type statement struct {
	ctx   context.Context
	queue func(*pgx.Batch)
	done  chan error
}

const lanes = 4

type writers [lanes]writer

func newWriters(db *pgxpool.Pool) writers {
	var group writers
	for i := range group {
		group[i] = newWriter(db)
	}
	return group
}

type writer chan statement

func (w writer) submit(ctx context.Context, queue func(*pgx.Batch)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	job := statement{ctx, queue, make(chan error, 1)}
	select {
	case w <- job:
		select {
		case err := <-job.done:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Drain only requests already waiting. Close observes the implicit transaction's commit.
func newWriter(db *pgxpool.Pool) writer {
	w := make(writer, 512)
	go func() {
		for first := range w {
			jobs := []statement{first}
			for len(w) > 0 && len(jobs) < 64 {
				jobs = append(jobs, <-w)
			}
			var b pgx.Batch
			active := jobs[:0]
			for _, j := range jobs {
				if err := j.ctx.Err(); err != nil {
					j.done <- err
					continue
				}
				j.queue(&b)
				active = append(active, j)
			}
			if len(active) == 0 {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := db.SendBatch(ctx, &b).Close()
			cancel()
			for _, j := range active {
				j.done <- err
			}
		}
	}()
	return w
}

const rateLua = rateBudget + "return 0"

const rateBudget = `
local t=redis.call('TIME')
local now=t[1]*1000000+t[2]
local next={}
for i,key in ipairs(KEYS) do
  local step=1000000/tonumber(ARGV[i*2-1])
  next[i]=math.max(now,tonumber(redis.call('GET',key)) or 0)+step
  local wait=next[i]-now-step*tonumber(ARGV[i*2])
  if wait>0 then return math.ceil(wait/1000) end
end
for i,key in ipairs(KEYS) do
  redis.call('SET',key,next[i],'PX',math.ceil((next[i]-now)/1000))
end
`
