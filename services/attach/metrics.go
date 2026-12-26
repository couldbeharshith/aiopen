package main

import (
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"
)

// Keep the same labels and buckets as common.metrics for cross-service queries.
var bounds = [...]float64{.001, .0025, .005, .01, .025, .05, .075, .1, .15, .25, .5, 1, 2.5, 5, 10}

type histogram struct {
	counts [len(bounds) + 1]atomic.Uint64
	nanos  atomic.Uint64
}

type routeMetrics struct {
	service, path string
	statuses      [600]atomic.Pointer[histogram]
}

type metrics struct {
	prefix                     string
	routes                     []*routeMetrics
	reserveCalls, reserveItems atomic.Uint64
}

type response struct {
	http.ResponseWriter
	status int
}

func (w *response) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (m *metrics) post(mux *http.ServeMux, service, path string, handler http.HandlerFunc) {
	route := &routeMetrics{service: service, path: path}
	// Start at zero so Prometheus can count the first incident after a deploy.
	for _, status := range []int{200, 201, 401, 404, 409, 422, 429, 500, 503} {
		route.statuses[status].Store(new(histogram))
	}
	m.routes = append(m.routes, route)
	mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		out := response{w, 200}
		handler(&out, r)
		elapsed := time.Since(start)
		slot := &route.statuses[out.status]
		h := slot.Load()
		if h == nil {
			slot.CompareAndSwap(nil, new(histogram))
			h = slot.Load()
		}
		bucket := 0
		for bucket < len(bounds) && elapsed.Seconds() > bounds[bucket] {
			bucket++
		}
		h.nanos.Add(uint64(elapsed))
		h.counts[bucket].Add(1)
		if out.status >= 400 && service != "checkout" {
			cid := w.Header().Get("X-Correlation-ID")
			if cid == "" {
				cid = r.Header.Get("X-Correlation-ID")
			}
			slog.Warn("request failed", "service", service, "route", path, "status", out.status, "correlation_id", cid)
		}
	})
}

func (m *metrics) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	if m.reserveCalls.Load() > 0 {
		fmt.Fprintf(w, "reserve_batch_size_count %d\nreserve_batch_size_sum %d\n", m.reserveCalls.Load(), m.reserveItems.Load())
	}
	var requests, failures, nanos uint64
	for _, route := range m.routes {
		for status := range route.statuses {
			h := route.statuses[status].Load()
			if h == nil {
				continue
			}
			labels := fmt.Sprintf("service=%q,route=%q,method=\"POST\",status=\"%d\"", route.service, route.path, status)
			var count uint64
			for i, b := range bounds {
				count += h.counts[i].Load()
				fmt.Fprintf(w, "http_request_duration_seconds_bucket{%s,le=\"%g\"} %d\n", labels, b, count)
			}
			count += h.counts[len(bounds)].Load()
			duration := h.nanos.Load()
			fmt.Fprintf(w, "http_request_duration_seconds_bucket{%s,le=\"+Inf\"} %d\n", labels, count)
			fmt.Fprintf(w, "http_request_duration_seconds_count{%s} %d\n", labels, count)
			fmt.Fprintf(w, "http_request_duration_seconds_sum{%s} %f\n", labels, float64(duration)/1e9)
			fmt.Fprintf(w, "http_requests_total{%s} %d\n", labels, count)
			requests += count
			nanos += duration
			if status >= 500 {
				failures += count
			}
		}
	}
	fmt.Fprintf(w, "%s_requests_total %d\n%[1]s_failures_total %[3]d\n%[1]s_duration_seconds_sum %[4]f\n", m.prefix, requests, failures, float64(nanos)/1e9)
}
