package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/singleflight"
)

// A missing flag (-1) costs no budget. A queued buyer gets -(position + 1).
// Use the same Redis tickets as inventory.admission for traced requests and retries.
const reserveRate = `
local sku=table.remove(KEYS)
local flash=redis.call('GET',sku)
if flash ~= '0' and flash ~= '1' then return -1 end
` + rateBudget + `
if flash == '0' then return 0 end
local user,limit,ttl=ARGV[5],tonumber(ARGV[6]),tonumber(ARGV[7])
local queue,used='queue:'..sku,'used:'..sku
redis.call('ZREMRANGEBYSCORE',queue,'-inf',now-ttl*1000000)
redis.call('ZADD',queue,'NX',now,user)
redis.call('EXPIRE',queue,ttl)
local rank=redis.call('ZRANK',queue,user)
if rank+(tonumber(redis.call('GET',used)) or 0)>=limit then return -rank-2 end
redis.call('ZREM',queue,user)
if redis.call('INCR',used)==1 then redis.call('PEXPIRE',used,1000) end
return 0
`

type sku struct {
	Store   string `json:"store_id"`
	Product string `json:"product_id"`
}

type hold struct {
	sku
	Qty     int32     `json:"qty"`
	ID      uuid.UUID `json:"reservation_id"`
	Expires time.Time `json:"expires_at"`
}

type decision struct {
	Outcome string
	ID      uuid.UUID
	Qty     int32
	Expires time.Time
}

type reservation struct {
	ctx      context.Context
	user     uuid.UUID
	qty      int32
	cid      string
	key      *string
	deadline time.Time
	done     chan decision
}

type reserveHandler struct {
	*admission
	metrics               *metrics
	db                    *pgxpool.Pool
	fallback              http.Handler
	ttl, maxQty, maxBatch int
	flashRate, ticketTTL  int
	budget, timeout       time.Duration
	refresh               singleflight.Group
	mu                    sync.Mutex
	queues                map[sku][]reservation
}

// A cache expiry must not send an entire hot SKU's traffic through the cold path.
func (s *reserveHandler) refreshFlash(key string, item sku) error {
	_, err, _ := s.refresh.Do(key, func() (any, error) {
		ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
		defer cancel()
		var flag string
		err := s.db.QueryRow(ctx, "SELECT is_flash::int::text FROM inventory WHERE store_id=$1 AND product_id=$2",
			item.Store, item.Product).Scan(&flag)
		if err != nil {
			return nil, err
		}
		return s.cache.SetNX(ctx, key, flag, time.Minute).Result()
	})
	return err
}

func newReserve(db *pgxpool.Pool, m *metrics) http.HandlerFunc {
	target := &url.URL{Scheme: "http", Host: "inventory-api:8000"}
	s := &reserveHandler{
		metrics: m, admission: newAdmission(reserveRate), db: db,
		fallback:  httputil.NewSingleHostReverseProxy(target),
		ttl:       seconds("RESERVATION_TTL_S"),
		maxQty:    seconds("RESERVE_MAX_QTY"),
		maxBatch:  seconds("RESERVE_BATCH_MAX_SIZE"),
		flashRate: seconds("ADMISSION_RATE"),
		ticketTTL: seconds("ADMISSION_PASS_TTL_S"),
		budget:    time.Duration(seconds("QUEUE_BUDGET_MS")) * time.Millisecond,
		timeout:   time.Duration(seconds("RESERVE_CALL_TIMEOUT_MS")) * time.Millisecond,
		queues:    make(map[sku][]reservation),
	}
	if s.maxBatch == 0 || s.ttl == 0 || s.flashRate == 0 || s.ticketTTL == 0 {
		panic("invalid reserve settings")
	}
	return s.handle
}

func (s *reserveHandler) handle(w http.ResponseWriter, r *http.Request) {
	cid := r.Header.Get("X-Correlation-ID")
	if cid == "" || len(cid) > 128 {
		cid = uuid.NewString()
	}
	w.Header().Set("X-Correlation-ID", cid)
	fail := func(status int, code string) {
		if status >= 429 && w.Header().Get("Retry-After") == "" {
			w.Header().Set("Retry-After", "1")
		}
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(map[string]any{"status": status, "code": code, "title": http.StatusText(status), "correlation_id": cid})
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		fail(429, "OVERLOADED")
		return
	}
	user, err := s.caller(r.Header.Get("Authorization"))
	if err != nil {
		fail(401, "UNAUTHENTICATED")
		return
	}
	if ct := r.Header.Get("Content-Type"); ct != "" && ct != "application/json" {
		media, _, _ := mime.ParseMediaType(ct)
		if media != "application/json" {
			s.fallback.ServeHTTP(w, r)
			return
		}
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8192))
	if err != nil {
		fail(422, "VALIDATION_FAILED")
		return
	}
	forward := func() {
		r.Body = io.NopCloser(bytes.NewReader(raw))
		r.Header.Set("X-Correlation-ID", cid)
		s.fallback.ServeHTTP(w, r)
	}
	var in struct {
		sku
		Qty int32 `json:"qty"`
	}
	if json.Unmarshal(raw, &in) != nil || in.Store == "" || in.Product == "" ||
		utf8.RuneCountInString(in.Store) > 128 || utf8.RuneCountInString(in.Product) > 128 ||
		in.Qty < 1 || int(in.Qty) > s.maxQty || r.Header.Get("Traceparent") != "" {
		forward()
		return
	}
	job := reservation{ctx: r.Context(), user: user, qty: in.Qty, cid: cid, done: make(chan decision, 1)}
	if keys := r.Header.Values("Idempotency-Key"); len(keys) > 0 {
		k := keys[0]
		if len(keys) != 1 || len(k) == 0 || len(k) > 255 || strings.IndexFunc(k, func(c rune) bool { return c < 33 || c > 126 }) >= 0 {
			fail(422, "VALIDATION_FAILED")
			return
		}
		job.key = &k
	}
	flash := fmt.Sprintf("flash:%d:%s:%s", utf8.RuneCountInString(in.Store), in.Store, in.Product)
	buyer := user.String()
	keys := []string{"ip:/api/cart/reserve:" + r.Header.Get("X-Real-IP"), "user:/api/cart/reserve:" + buyer, flash}
	var args [7]any
	copy(args[:4], s.limits)
	args[4], args[5], args[6] = buyer, s.flashRate, s.ticketTTL
	wait, err := s.rate.Run(r.Context(), s.cache, keys, args[:]...).Int()
	if err == nil && wait == -1 && s.refreshFlash(flash, in.sku) == nil {
		wait, err = s.rate.Run(r.Context(), s.cache, keys, args[:]...).Int()
	}
	if err != nil {
		fail(503, "ADMISSION_UNAVAILABLE")
		return
	}
	switch {
	case wait == -1:
		forward()
		return
	case wait < -1:
		position := -wait - 1
		w.Header().Set("X-Queue-Position", strconv.Itoa(position))
		w.Header().Set("Retry-After", strconv.Itoa(1+(position-1)/s.flashRate))
		fail(429, "WAITING_ROOM")
		return
	case wait > 0:
		w.Header().Set("Retry-After", strconv.Itoa(1+(wait-1)/1000))
		fail(429, "RATE_LIMITED")
		return
	}
	job.deadline = time.Now().Add(s.budget)
	s.enqueue(in.sku, job)
	select {
	case <-r.Context().Done():
		return
	case d := <-job.done:
		switch d.Outcome {
		case "GRANTED", "REPLAY":
			if d.Qty != in.Qty {
				fail(422, "IDEMPOTENCY_KEY_REUSED")
				return
			}
			if d.Outcome == "REPLAY" {
				w.Header().Set("Idempotent-Replayed", "true")
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(201)
			json.NewEncoder(w).Encode(hold{in.sku, d.Qty, d.ID, d.Expires})
		case "LIMIT":
			fail(409, "PURCHASE_LIMIT")
		case "SOLD_OUT":
			fail(409, "SOLD_OUT")
		case "NOT_FOUND":
			fail(404, "NOT_FOUND")
		case "OVERLOADED":
			fail(429, "OVERLOADED")
		default:
			fail(503, "DATABASE_UNAVAILABLE")
		}
	}
}

// One drain per active SKU. Keep the slot while SQL runs so later arrivals
// form the next batch instead of waiting on the same PostgreSQL row.
func (s *reserveHandler) enqueue(k sku, j reservation) {
	s.mu.Lock()
	q, running := s.queues[k]
	s.queues[k] = append(q, j)
	s.mu.Unlock()
	if !running {
		go s.drain(k)
	}
}

func (s *reserveHandler) drain(k sku) {
	for {
		s.mu.Lock()
		q := s.queues[k]
		if len(q) == 0 {
			delete(s.queues, k)
			s.mu.Unlock()
			return
		}
		// Under load PostgreSQL itself supplies the batching window.
		if len(q) < 12 {
			if wait := time.Until(q[0].deadline.Add(5*time.Millisecond - s.budget)); wait > 0 {
				s.mu.Unlock()
				time.Sleep(wait)
				continue
			}
		}
		n := min(len(q), s.maxBatch)
		s.queues[k] = q[n:]
		s.mu.Unlock()
		batch := q[:n:n]
		now := time.Now()
		active := batch[:0]
		for _, j := range batch {
			if j.ctx.Err() != nil {
				continue
			}
			if now.After(j.deadline) {
				j.done <- decision{Outcome: "OVERLOADED"}
			} else {
				active = append(active, j)
			}
		}
		if len(active) == 0 {
			continue
		}
		s.metrics.reserveCalls.Add(1)
		s.metrics.reserveItems.Add(uint64(len(active)))
		results, err := s.reserve(k, active)
		if err != nil {
			slog.Error("reservation batch failed", "size", len(active), "error", err)
		}
		for i, j := range active {
			var d decision
			if err == nil {
				d = results[i]
			}
			j.done <- d
		}
	}
}

const reserveSQL = `
SELECT outcome, coalesce(reservation_id,'00000000-0000-0000-0000-000000000000'::uuid),
       coalesce(qty,0),coalesce(expires_at,now())
FROM inventory.reserve_batch($1,$2,make_interval(secs=>$3),$4::uuid[],$5::int[],NULL,$6::text[],$7::text[])
ORDER BY ord`

func (s *reserveHandler) reserve(k sku, batch []reservation) ([]decision, error) {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	users := make([]uuid.UUID, len(batch))
	qty := make([]int32, len(batch))
	cids := make([]string, len(batch))
	var keys []*string
	for i, j := range batch {
		users[i], qty[i], cids[i] = j.user, j.qty, j.cid
		if j.key != nil {
			if keys == nil {
				keys = make([]*string, len(batch))
			}
			keys[i] = j.key
		}
	}
	rows, err := s.db.Query(ctx, reserveSQL, k.Store, k.Product, float64(s.ttl), users, qty, keys, cids)
	if err != nil {
		return nil, err
	}
	// CollectRows checks the final command status before any client receives a grant.
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[decision])
	if err != nil {
		return nil, err
	}
	if len(out) == 0 {
		out = make([]decision, len(batch))
		for i := range out {
			out[i].Outcome = "NOT_FOUND"
		}
	}
	if len(out) != len(batch) {
		return nil, fmt.Errorf("unexpected count %d", len(out))
	}
	return out, nil
}
