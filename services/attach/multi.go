package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/google/uuid"
)

type attachment struct {
	Reservation, Order, User uuid.UUID
	Correlation              string
}
type result struct {
	details
	Status int
}
type request struct {
	item attachment
	done chan result
}

func (c *checkout) attach(ctx context.Context, o order, user uuid.UUID, cid string) (details, int) {
	if c.pending[0] == nil {
		return c.single(ctx, o, user, cid)
	}
	job := request{attachment{o.Reservation, o.ID, user, cid}, make(chan result, 1)}
	select {
	case c.pending[o.ID[15]%lanes] <- job:
	case <-ctx.Done():
		return details{}, 503
	}
	select {
	case res := <-job.done:
		return res.details, res.Status
	case <-ctx.Done():
		return details{}, 503
	}
}

func (c *checkout) group(q chan request) {
	for first := range q {
		jobs := []request{first}
		for len(q) > 0 && len(jobs) < 64 {
			jobs = append(jobs, <-q)
		}
		items := make([]attachment, len(jobs))
		for i, j := range jobs {
			items[i] = j.item
		}
		responses := c.send(items)
		// A timed-out call may have committed. Replay the identical bindings once.
		if responses == nil {
			responses = c.send(items)
		}
		for i, j := range jobs {
			if len(responses) != len(jobs) {
				j.done <- result{Status: 503}
			} else {
				j.done <- responses[i]
			}
		}
	}
}

func (c *checkout) send(items []attachment) []result {
	body, _ := json.Marshal(items)
	req, err := http.NewRequest("POST", os.Getenv("INVENTORY_INTERNAL_URL")+"/internal/reservations/attach", bytes.NewReader(body))
	if err != nil {
		return nil
	}
	req.Header.Set("Authorization", "Bearer "+c.token())
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Correlation-ID", items[0].Correlation)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	var out []result
	if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&out) != nil {
		return nil
	}
	return out
}

// The sorted input locks reservations consistently. Ordinality maps results back to callers.
const attachManySQL = `WITH items AS MATERIALIZED (
 SELECT * FROM unnest($1::uuid[],$2::uuid[],$3::uuid[]) WITH ORDINALITY AS i(rid,oid,uid,pos)
 ORDER BY rid
)
SELECT i.pos,r.outcome,coalesce(r.store_id,''),coalesce(r.product_id,''),coalesce(r.qty,0),
 coalesce(r.unit_price_paise*r.qty,0),coalesce(r.expires_at,now())
FROM items i CROSS JOIN LATERAL inventory.attach_reservation(i.rid,i.oid,i.uid,make_interval(secs=>$4)) r`

func (s *server) attachMany(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r.Header.Get("Authorization")) {
		w.WriteHeader(401)
		return
	}
	var items []attachment
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 65536)).Decode(&items) != nil || len(items) == 0 || len(items) > 64 {
		w.WriteHeader(422)
		return
	}
	start := time.Now()
	defer func() { s.metrics.requests.Add(1); s.metrics.nanos.Add(uint64(time.Since(start))) }()
	ids, orders, users := make([]uuid.UUID, len(items)), make([]uuid.UUID, len(items)), make([]uuid.UUID, len(items))
	for i, item := range items {
		ids[i], orders[i], users[i] = item.Reservation, item.Order, item.User
	}
	rows, err := s.db.Query(r.Context(), attachManySQL, ids, orders, users, float64(s.hold))
	out := make([]result, len(items))
	if err == nil {
		defer rows.Close()
		for rows.Next() {
			var pos int
			var outcome string
			var v result
			err = rows.Scan(&pos, &outcome, &v.Store, &v.Product, &v.Qty, &v.Amount, &v.Expires)
			if err != nil {
				break
			}
			switch outcome {
			case "ATTACHED", "ALREADY_ATTACHED":
				v.Status = 200
			case "NOT_FOUND":
				v.Status = 404
			case "NOT_ACTIVE":
				v.Status = 409
			default:
				v.Status = 503
			}
			out[pos-1] = v
		}
		if err == nil {
			err = rows.Err()
		}
	}
	if err != nil {
		s.metrics.failures.Add(1)
		slog.Error("attachment batch failed", "correlation_id", items[0].Correlation)
		w.WriteHeader(503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out)
}
