package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Sample struct {
	Current  bool      `json:"sample_current"` // True while the owner has supplied a recent sample on its own clock.
	Phase    string    `json:"phase"`          // Lifecycle phase reported by this process.
	Node     string    `json:"node_id"`        // Node identity in the process snapshot.
	Disk     string    `json:"disk_id"`        // Disk identity in the process snapshot.
	Role     string    `json:"role"`           // Module which produced the sample.
	At       int64     `json:"sample_ms"`      // Unix milliseconds at collection.
	Used     *uint64   `json:"used_bytes"`     // Physical backend bytes in use or null when unknown.
	Capacity *uint64   `json:"usable_bytes"`   // Usable backend bytes or null when unknown.
	Free     *uint64   `json:"free_bytes"`     // Available backend bytes or null when unknown.
	received time.Time // Admin clock when the owner confirmed this sample was current.
}
type Console struct {
	config       Config                  // Validated deployment settings shared by all HTTP handlers.
	store        Store                   // Private PostgreSQL catalog for this deployment.
	http         *http.Client            // Bounded transport for read-only process requests.
	mu           sync.RWMutex            // Protects replacement of the advertised directory and samples.
	catalog      Catalog                 // Last complete directory published to readers.
	indexed      map[string]Target       // Registry lookup by role and stable disk ID or service address.
	samples      map[string]Sample       // Immutable measurements from a bounded sampling round.
	leases       map[string]leaseHistory // Observed incidents and exposure by disk in the last complete directory.
	problem      string                  // Discovery or persistence failure visible alongside the last full catalog.
	live         bool                    // Only a complete live discovery authorizes forwarding to processes.
	nextSample   int                     // First target to consider on the next bounded sampling round.
	bootstrapped bool                    // Only the refresh goroutine reads and writes this field.
	slots        chan struct{}           // Upper bound on concurrent on-demand requests, independent from sampling.
}

func newConsole(c Config, s Store) *Console {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil
	tr.MaxConnsPerHost = 4
	return &Console{config: c, store: s, http: &http.Client{Timeout: 2 * time.Second, Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, problem: "Waiting for PostgreSQL and RootServer", slots: make(chan struct{}, 16)}
}
func (c *Console) install(cat Catalog, live bool) {
	index := make(map[string]Target, len(cat.Targets))
	for _, t := range cat.Targets {
		index[t.key()] = t
	}
	// The refresh goroutine is the sole publisher. Build the next immutable view outside the lock so
	// a large inventory walk does not delay operator requests or Prometheus scrapes.
	c.mu.RLock()
	old, previous, history, samples, wasLive := c.catalog, c.indexed, c.leases, c.samples, c.live
	c.mu.RUnlock()
	leases := nextLeaseHistory(old, previous, history, cat, wasLive && live && cat.At.Sub(old.At) <= c.freshnessWindow())
	// Keep a completed sample visible during the next round only while its process identity and lease still match.
	carry := make(map[string]Sample)
	if live {
		now := time.Now()
		for key, s := range samples {
			if t, ok := index[key]; ok && previous[key].Route == t.Route && t.Expires.After(now) {
				carry[key] = s
			}
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.catalog = cat
	c.indexed = index
	c.leases = leases
	c.samples = carry
	c.live = live
	if live {
		c.problem = ""
	} else {
		c.problem = "Showing saved inventory while waiting for RootServer"
	}
}
func (c *Console) remote(ctx context.Context, t Target, path string, limit int64) ([]byte, int, string, error) {
	if !t.Expires.After(time.Now()) || t.Route == "" {
		return nil, 0, "", errors.New("process lease expired or dashboard disabled")
	}
	a, instance := t.address()
	req, e := http.NewRequestWithContext(ctx, "GET", "http://"+a+path, nil)
	if e != nil {
		return nil, 0, "", e
	}
	res, e := c.http.Do(req)
	if e != nil {
		return nil, 0, "", errors.New("process dashboard unreachable")
	}
	defer res.Body.Close()
	if res.Header.Get("X-Kyte-Dashboard-Instance") != instance {
		return nil, 0, "", errors.New("process changed since inventory refresh")
	}
	b, e := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if int64(len(b)) > limit {
		return nil, 0, "", errors.New("process response exceeds size limit")
	}
	return b, res.StatusCode, res.Header.Get("Content-Type"), e
}
func (c *Console) collect(ctx context.Context, cat Catalog) map[string]Sample {
	samples := make(map[string]Sample, len(cat.Targets))
	c.mu.RLock()
	previous := c.samples // install retained only matching process incarnations.
	c.mu.RUnlock()
	jobs := make(chan Target)
	var wg sync.WaitGroup
	var mu sync.Mutex
	for i := 0; i < c.config.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range jobs {
				b, code, _, err := c.remote(ctx, t, "/api/status", 128<<10)
				var s Sample
				if err == nil && code == 200 && json.Unmarshal(b, &s) == nil && s.At != 0 && s.Current && s.Role == roleName(t.Role) && (t.Role != "cs" || (t.Disk == s.Disk && t.Node == s.Node)) {
					key := t.key()
					s.received = time.Now()
					// A reachable HTTP listener can keep serving a stalled owner's last publication.
					// Measure its age locally without comparing wall clocks on different machines.
					if last, ok := previous[key]; ok && last.At == s.At {
						s.received = last.received
					}
					mu.Lock()
					samples[key] = s
					mu.Unlock()
				}
			}
		}()
	}
	start := c.nextSample
send:
	for i := 0; i < len(cat.Targets); i++ {
		pos := (start + i) % len(cat.Targets)
		t := cat.Targets[pos]
		c.nextSample = pos
		if t.Route == "" || !t.Expires.After(time.Now()) {
			continue
		}
		select {
		case jobs <- t:
			c.nextSample = (pos + 1) % len(cat.Targets)
		case <-ctx.Done():
			break send
		}
	}
	close(jobs)
	wg.Wait()
	return samples
}
func roleName(s string) string {
	switch s {
	case "rs":
		return "RootServer"
	case "ms":
		return "MetaServer"
	case "cs":
		return "ChunkServer"
	}
	return ""
}
func (c *Console) refresh(ctx context.Context) error {
	if !c.bootstrapped {
		deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
		cat, e := c.store.load(deadline)
		cancel()
		if e != nil {
			return fmt.Errorf("admin catalog unavailable: %w", e)
		}
		if cat.Cluster != "" {
			c.install(cat, false)
		}
		c.bootstrapped = true
	}
	c.mu.RLock()
	scope := c.catalog.Cluster
	c.mu.RUnlock()
	var cat Catalog
	var e error
	for _, seed := range c.config.Roots {
		cat, e = discover(ctx, seed, scope)
		if e == nil {
			break
		}
	}
	if e != nil {
		return fmt.Errorf("RootServer inventory unavailable: %w", e)
	}
	deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
	e = c.store.save(deadline, cat)
	cancel()
	if e != nil {
		return fmt.Errorf("cannot save complete inventory: %w", e)
	}
	c.install(cat, true)
	sampling, cancel := context.WithTimeout(ctx, time.Duration(c.config.Refresh)*time.Second)
	samples := c.collect(sampling, cat)
	cancel()
	c.mu.Lock()
	c.samples = samples
	c.mu.Unlock()
	return nil
}
func (c *Console) run(ctx context.Context) {
	var last string
	for ctx.Err() == nil {
		e := c.refresh(ctx)
		delay := time.Duration(c.config.Refresh) * time.Second
		if e != nil && ctx.Err() == nil {
			c.mu.Lock()
			c.problem = e.Error()
			c.live = false
			c.mu.Unlock()
			if last != e.Error() {
				log.Printf("inventory refresh: %v", e)
				last = e.Error()
			}
			if delay > 5*time.Second {
				delay = 5 * time.Second
			}
		} else if last != "" {
			log.Print("inventory refresh recovered")
			last = ""
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}
func (c *Console) process(w http.ResponseWriter, r *http.Request) {
	role, key, kind := r.PathValue("role"), r.PathValue("key"), r.PathValue("kind")
	paths := map[string]string{"status": "/api/status", "config": "/api/config", "metrics": "/metrics", "logs": "/api/logs"}
	path, ok := paths[kind]
	if !ok {
		http.NotFound(w, r)
		return
	}
	after := r.URL.Query().Get("before")
	if after != "" {
		if kind != "logs" || len(after) > 2048 || strings.Trim(after, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-=_;:") != "" {
			http.Error(w, "invalid log cursor", 400)
			return
		}
		path += "?before=" + after
	}
	c.mu.RLock()
	t, ok := c.indexed[role+"/"+key]
	live := c.confirmed(c.catalog, c.live, time.Now())
	c.mu.RUnlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	if !live || !t.Expires.After(time.Now()) || t.Route == "" {
		http.Error(w, "No current management route", 503)
		return
	}
	if kind == "logs" && after != "" {
		_, boot := t.address()
		if r.URL.Query().Get("instance") != boot {
			http.Error(w, "Log source restarted. Refresh the tail.", 409)
			return
		}
	}
	select {
	case c.slots <- struct{}{}:
		defer func() { <-c.slots }()
	default:
		http.Error(w, "Diagnostic requests busy", 429)
		return
	}
	b, code, typ, e := c.remote(r.Context(), t, path, 2<<20)
	if e != nil {
		http.Error(w, e.Error(), 502)
		return
	}
	if kind == "logs" {
		_, boot := t.address()
		w.Header().Set("X-Kyte-Dashboard-Instance", boot)
	}
	w.Header().Set("Content-Type", typ)
	w.WriteHeader(code)
	w.Write(b)
}
func sendJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}
func (c *Console) targets(w http.ResponseWriter, r *http.Request) {
	c.mu.RLock()
	cat, live := c.catalog, c.live
	c.mu.RUnlock()
	// An HTTP-SD client retains the previous list after a 503. Withdraw its targets explicitly on discovery loss.
	if !c.confirmed(cat, live, time.Now()) {
		sendJSON(w, []any{})
		return
	}
	type group struct {
		Targets []string          `json:"targets"`
		Labels  map[string]string `json:"labels"`
	}
	groups := []group{}
	for _, t := range cat.Targets {
		if t.Route == "" || !t.Expires.After(time.Now()) {
			continue
		}
		a, boot := t.address()
		groups = append(groups, group{[]string{a}, map[string]string{"kyte_cluster": cat.Cluster, "kyte_role": t.Role, "kyte_node": t.Node, "kyte_disk": t.Disk, "instance": t.RPC, "__param_instance": boot}})
	}
	sendJSON(w, groups)
}
func (c *Console) summary(w http.ResponseWriter, r *http.Request) {
	c.mu.RLock()
	cat, samples, problem, live := c.catalog, c.samples, c.problem, c.live
	c.mu.RUnlock()
	query := r.URL.Query()
	offset, err := strconv.Atoi(query.Get("offset"))
	if query.Get("offset") == "" {
		offset = 0
		err = nil
	}
	const pageSize = 100
	role, q := query.Get("role"), strings.ToLower(query.Get("q"))
	if err != nil || offset < 0 || len(q) > 128 || (role != "" && roleName(role) == "") {
		http.Error(w, "invalid directory filter", 400)
		return
	}
	page := Catalog{Cluster: cat.Cluster, At: cat.At, Targets: make([]Target, 0, pageSize)}
	shown := make(map[string]Sample)
	nodes := make(map[string]struct{})
	counts := map[string]int{"cs": 0, "rs": 0, "ms": 0, "live_disks": 0, "sampled_disks": 0}
	var used uint64
	matches := 0
	now := time.Now().UTC()
	maxAge := c.freshnessWindow()
	live = c.confirmed(cat, live, now)
	if !live && problem == "" {
		problem = "Waiting for a current RootServer directory"
	}
	for _, t := range cat.Targets {
		counts[t.Role]++
		sample, ok := samples[t.key()]
		if t.Role == "cs" {
			nodes[t.Node] = struct{}{}
			if live && t.Expires.After(now) {
				counts["live_disks"]++
				if ok && sample.freshCapacity(now, maxAge) {
					used += *sample.Used
					counts["sampled_disks"]++
				}
			}
		}
		if (role != "" && t.Role != role) || (q != "" && !strings.Contains(t.Node, q) && !strings.Contains(t.Disk, q) && !strings.Contains(t.RPC, q) && !strings.Contains(strings.ToLower(roleName(t.Role)), q)) {
			continue
		}
		if matches >= offset && len(page.Targets) < pageSize {
			page.Targets = append(page.Targets, t)
			if live && ok && t.Expires.After(now) && now.Sub(sample.received) <= maxAge {
				shown[t.key()] = sample
			}
		}
		matches++
	}
	counts["nodes"] = len(nodes)
	sendJSON(w, map[string]any{"catalog": page, "samples": shown, "counts": counts, "used_bytes": used, "matches": matches,
		"page_size": pageSize, "problem": problem, "live": live, "monitoring": c.config.Monitoring, "now": now})
}
func origin(c Config) string {
	if c.PublicURL != "" {
		return strings.TrimRight(c.PublicURL, "/")
	}
	host := c.Listen
	if strings.HasPrefix(host, "0.0.0.0:") {
		host = strings.Replace(host, "0.0.0.0", "127.0.0.1", 1)
	}
	return (&url.URL{Scheme: "http", Host: host}).String()
}
