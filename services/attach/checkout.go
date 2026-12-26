package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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
type details struct {
	Store   string    `json:"store_id"`
	Product string    `json:"product_id"`
	Qty     int       `json:"qty"`
	Amount  int64     `json:"amount_paise"`
	Expires time.Time `json:"expires_at"`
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
	buyers   [4096]atomic.Pointer[verifiedBuyer]
	cache    *redis.Client
	rate     *redis.Script
	limits   []any
	slots    chan struct{}
	identity ed25519.PublicKey
	skew     time.Duration
}
type checkout struct {
	*admission
	pending      [lanes]chan request
	db           *pgxpool.Pool
	bind, insert writers
	http         *http.Client
	private      ed25519.PrivateKey
	mu           sync.Mutex
	serviceToken string
	refresh      time.Time
	grace        time.Duration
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
	data, err := os.ReadFile("/run/secrets/service-checkout.pem")
	if err != nil {
		panic("missing service key")
	}
	block, _ := pem.Decode(data)
	if block == nil {
		panic("bad service key")
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		panic("invalid service key")
	}
	c := &checkout{db: db, bind: newWriters(db), insert: newWriters(db), admission: newAdmission(rateLua),
		private: key.(ed25519.PrivateKey), grace: time.Duration(seconds("RESERVATION_GRACE_S")) * time.Second,
		http: &http.Client{Timeout: time.Duration(seconds("INVENTORY_ATTACH_TIMEOUT_MS")) * time.Millisecond,
			Transport:     &http.Transport{MaxIdleConnsPerHost: 256, IdleConnTimeout: 30 * time.Second},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	if os.Getenv("INVENTORY_INTERNAL_URL") == "http://inventory-attach:8000" {
		for i := range c.pending {
			c.pending[i] = make(chan request, 128)
			go c.group(c.pending[i])
		}
	}
	return c.handle
}

func (c *admission) caller(header string) (uuid.UUID, error) {
	raw, ok := strings.CutPrefix(header, "Bearer ")
	if !ok || len(raw) > 4096 {
		return uuid.Nil, errors.New("missing token")
	}
	digest := sha256.Sum256([]byte(raw))
	slot := &c.buyers[(uint16(digest[0])<<8|uint16(digest[1]))%4096]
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

func (c *checkout) token() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	if now.After(c.refresh) {
		t := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{"iss": "checkout", "aud": "inventory", "iat": now.Unix(), "exp": now.Unix() + 300})
		t.Header["kid"] = "checkout"
		c.serviceToken, _ = t.SignedString(c.private)
		c.refresh = now.Add(4 * time.Minute)
	}
	return c.serviceToken
}

func (c *checkout) single(ctx context.Context, o order, user uuid.UUID, cid string) (details, int) {
	var d details
	body, _ := json.Marshal(map[string]uuid.UUID{"order_id": o.ID, "user_id": user})
	url := os.Getenv("INVENTORY_INTERNAL_URL") + "/internal/reservations/" + o.Reservation.String() + "/attach"
	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(body))
	if err != nil {
		return d, 503
	}
	req.Header.Set("Authorization", "Bearer "+c.token())
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Correlation-ID", cid)
	resp, err := c.http.Do(req)
	if err != nil {
		return d, 503
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return d, resp.StatusCode
	}
	if json.NewDecoder(resp.Body).Decode(&d) != nil || d.Qty < 1 || d.Expires.IsZero() {
		return d, 503
	}
	return d, 200
}

const bindSQL = `WITH bound AS (
 INSERT INTO checkout_keys VALUES ($1,$2,$3)
 ON CONFLICT(user_id,key) DO UPDATE SET key=excluded.key RETURNING reservation_id
)
SELECT bound.reservation_id=$3,coalesce(o.status,''),coalesce(o.amount_paise,0)
FROM bound LEFT JOIN orders o ON o.id=$4 AND o.user_id=$1`

const createSQL = `WITH created AS (
 INSERT INTO orders(id,reservation_id,user_id,store_id,product_id,qty,amount_paise,correlation_id,deadline)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING RETURNING id
)
INSERT INTO outbox(topic,key,event_type,payload)
SELECT 'checkout.orders.v1',$10,'order.created',$11 FROM created`

func (c *checkout) create(ctx context.Context, o order, user uuid.UUID, d details, cid string) (bool, error) {
	eventID, err := uuid.NewV7()
	if err != nil {
		return false, err
	}
	data := map[string]any{"order_id": o.ID, "reservation_id": o.Reservation, "user_id": user, "store_id": d.Store, "product_id": d.Product, "qty": d.Qty, "amount_paise": d.Amount, "status": "PENDING_PAYMENT", "reason": nil}
	payload := map[string]any{"id": eventID, "type": "order.created", "source": "checkout", "time": time.Now().UTC(), "correlation_id": cid, "aggregate_id": o.ID, "aggregate_version": 1, "schema_version": 1, "data": data}
	created := false
	err = c.insert[o.ID[15]%lanes].submit(ctx, func(b *pgx.Batch) {
		b.Queue(createSQL, o.ID, o.Reservation, user, d.Store, d.Product, d.Qty, d.Amount, cid, d.Expires.Add(-c.grace), o.ID.String(), payload).Exec(func(tag pgconn.CommandTag) error { created = tag.RowsAffected() == 1; return nil })
	})
	return created, err
}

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
		json.NewEncoder(w).Encode(map[string]any{"status": status, "code": code, "title": http.StatusText(status), "correlation_id": cid})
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
	if err != nil || json.Unmarshal(raw, &input) != nil || input.Reservation == nil || len(key) < 1 || len(key) > 255 || strings.IndexFunc(key, func(r rune) bool { return r < 33 || r > 126 }) >= 0 {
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
	var bound bool
	err = c.bind[user[15]%lanes].submit(ctx, func(b *pgx.Batch) {
		b.Queue(bindSQL, user, key, o.Reservation, o.ID).QueryRow(func(row pgx.Row) error { return row.Scan(&bound, &o.Status, &o.Amount) })
	})
	if err != nil {
		fail(503, "DATABASE_UNAVAILABLE")
		return
	}
	if !bound {
		fail(422, "IDEMPOTENCY_KEY_REUSED")
		return
	}
	replay := true
	if o.Status == "" {
		d, status := c.attach(ctx, o, user, cid)
		switch status {
		case 404:
			fail(404, "NOT_FOUND")
			return
		case 429:
			fail(429, "OVERLOADED")
			return
		case 409:
		case 200:
			created, err := c.create(ctx, o, user, d, cid)
			if err != nil {
				fail(503, "ORDER_UNAVAILABLE")
				return
			}
			if created {
				o.Status = "PENDING_PAYMENT"
				o.Amount = d.Amount
				replay = false
			}
		default:
			fail(503, "INVENTORY_UNAVAILABLE")
			return
		}
		if replay {
			err = c.db.QueryRow(ctx, "SELECT status,amount_paise FROM orders WHERE id=$1 AND user_id=$2", o.ID, user).Scan(&o.Status, &o.Amount)
			if errors.Is(err, pgx.ErrNoRows) {
				fail(409, "RESERVATION_NOT_ACTIVE")
				return
			}
			if err != nil {
				fail(503, "DATABASE_UNAVAILABLE")
				return
			}
		}
	}
	if replay {
		w.Header().Set("Idempotent-Replayed", "true")
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(201)
	json.NewEncoder(w).Encode(o)
}

type statement struct {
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
	job := statement{queue, make(chan error, 1)}
	select {
	case w <- job:
		return <-job.done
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
			for _, j := range jobs {
				j.queue(&b)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := db.SendBatch(ctx, &b).Close()
			cancel()
			for _, j := range jobs {
				j.done <- err
			}
		}
	}()
	return w
}

const rateLua = `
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
return 0
`
