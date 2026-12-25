// pingwatch: dead-man switch for cron jobs. Late or failed ping sends an ntfy push.
// State lives in SQLite (pure Go driver, no CGO).
// ponytail: cron scans every non-paused row each minute; fine to tens of thousands of checks,
// add a due_at column + index (see pingwatch-cloudflare) beyond that.
package main

import (
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	_ "embed"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	_ "time/tzdata" // Alpine needs no tzdata package

	_ "modernc.org/sqlite"
)

//go:embed assets/favicon.png
var favicon []byte

var (
	slugRe  = regexp.MustCompile(`^[a-z0-9_.-]{1,100}$`)
	topicRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	prioRe  = regexp.MustCompile(`^(min|low|default|high|urgent|[1-5])$`)
	durRe   = regexp.MustCompile(`^(\d+)([smhdw]?)$`)
	codeRe  = regexp.MustCompile(`^\d+$`)
	unit    = map[string]int64{"": 1, "s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}
)

// parseDuration: seconds or number+s|m|h|d|w, 60 s to 365 d.
func parseDuration(v string) (int64, bool) {
	m := durRe.FindStringSubmatch(v)
	if m == nil {
		return 0, false
	}
	n, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil || n > 365*86400 { // also guards overflow below
		return 0, false
	}
	s := n * unit[m[2]]
	return s, s >= 60 && s <= 365*86400
}

func dur(s int64) string {
	switch {
	case s%86400 == 0:
		return fmt.Sprintf("%dd", s/86400)
	case s%3600 == 0:
		return fmt.Sprintf("%dh", s/3600)
	case s%60 == 0:
		return fmt.Sprintf("%dm", s/60)
	}
	return fmt.Sprintf("%ds", s)
}

func ago(s int64) string {
	switch {
	case s >= 86400:
		return fmt.Sprintf("%dd", (s+43200)/86400)
	case s >= 3600:
		return fmt.Sprintf("%dh", (s+1800)/3600)
	case s >= 60:
		return fmt.Sprintf("%dm", (s+30)/60)
	}
	return fmt.Sprintf("%ds", s)
}

// Check: zero value of Topic/Priority/LastPing/StartedAt/AlertedAt means unset.
type Check struct {
	Slug      string `json:"slug"`
	Timeout   int64  `json:"timeout"`
	Grace     int64  `json:"grace"`
	Topic     string `json:"topic,omitempty"`
	Priority  string `json:"priority,omitempty"`
	Status    string `json:"status"` // new | up | down | paused
	LastPing  int64  `json:"last_ping,omitempty"`
	StartedAt int64  `json:"started_at,omitempty"`
	AlertedAt int64  `json:"alerted_at,omitempty"`
	LastBody  string `json:"last_body,omitempty"`
	LastIP    string `json:"last_ip,omitempty"`
	LastUA    string `json:"last_ua,omitempty"`
	LastEvent string `json:"last_event,omitempty"`    // ok | fail | start | pause | resume
	LastExit  int64  `json:"last_exit,omitempty"`     // exit code of the last /fail; 0 after a success
	LastDur   int64  `json:"last_duration,omitempty"` // seconds from /start to the last finish; 0 = no /start seen
	LastStart int64  `json:"last_start,omitempty"`
	LastFail  int64  `json:"last_fail,omitempty"`
	CreatedAt int64  `json:"created_at"`
}

type App struct {
	mu        sync.Mutex
	db        *sql.DB
	key       string
	ntfyURL   string
	ntfyTopic string
	watchdog  string
	loc       *time.Location
	defTO     int64
	defGrace  int64
	realert   int64 // 0 = alert once
	now       func() int64
	hc        *http.Client
}

const schema = `CREATE TABLE IF NOT EXISTS checks (
  slug       TEXT PRIMARY KEY,
  timeout    INTEGER NOT NULL,
  grace      INTEGER NOT NULL,
  topic      TEXT NOT NULL DEFAULT '',
  priority   TEXT NOT NULL DEFAULT '',
  status     TEXT NOT NULL DEFAULT 'new' CHECK (status IN ('new','up','down','paused')),
  last_ping  INTEGER NOT NULL DEFAULT 0,
  started_at INTEGER NOT NULL DEFAULT 0,
  alerted_at INTEGER NOT NULL DEFAULT 0,
  last_body  TEXT NOT NULL DEFAULT '',
  last_ip    TEXT NOT NULL DEFAULT '',
  last_ua    TEXT NOT NULL DEFAULT '',
  last_event TEXT NOT NULL DEFAULT '',
  last_exit  INTEGER NOT NULL DEFAULT 0,
  last_dur   INTEGER NOT NULL DEFAULT 0,
  last_start INTEGER NOT NULL DEFAULT 0,
  last_fail  INTEGER NOT NULL DEFAULT 0,
  created_at INTEGER NOT NULL
) STRICT`

const cols = `slug,timeout,grace,topic,priority,status,last_ping,started_at,alerted_at,last_body,last_ip,last_ua,last_event,last_exit,last_dur,last_start,last_fail,created_at`

func newApp(file string) (*App, error) {
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", "file:"+file+"?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1) // one writer; the app mutex serializes anyway
	if _, err = db.Exec(schema); err != nil {
		db.Close()
		return nil, err
	}
	// ponytail: add-column migration for older DBs; drop entries once all are upgraded.
	for _, col := range []string{"last_ip TEXT", "last_ua TEXT", "last_event TEXT", "last_exit INTEGER", "last_dur INTEGER", "last_start INTEGER", "last_fail INTEGER"} {
		def := " NOT NULL DEFAULT 0"
		if strings.HasSuffix(col, "TEXT") {
			def = " NOT NULL DEFAULT ''"
		}
		if _, err = db.Exec("ALTER TABLE checks ADD COLUMN " + col + def); err != nil && !strings.Contains(err.Error(), "duplicate column") {
			db.Close()
			return nil, err
		}
	}
	return &App{
		db: db, loc: time.UTC, ntfyTopic: "pingwatch",
		defTO: 86400, defGrace: 3600, hc: &http.Client{Timeout: 10 * time.Second},
		now: func() int64 { return time.Now().Unix() },
	}, nil
}

// list returns checks matching a constant WHERE clause, ordered by slug.
func (a *App) list(where string, args ...any) ([]*Check, error) {
	rows, err := a.db.Query("SELECT "+cols+" FROM checks WHERE "+where+" ORDER BY slug", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Check
	for rows.Next() {
		c := &Check{}
		if err := rows.Scan(&c.Slug, &c.Timeout, &c.Grace, &c.Topic, &c.Priority, &c.Status,
			&c.LastPing, &c.StartedAt, &c.AlertedAt, &c.LastBody, &c.LastIP, &c.LastUA, &c.LastEvent, &c.LastExit, &c.LastDur, &c.LastStart, &c.LastFail, &c.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// get returns nil, nil when the slug does not exist.
func (a *App) get(slug string) (*Check, error) {
	cs, err := a.list("slug = ?", slug)
	if len(cs) == 0 {
		return nil, err
	}
	return cs[0], err
}

func (a *App) put(c *Check) error {
	_, err := a.db.Exec(`INSERT OR REPLACE INTO checks (`+cols+`) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		c.Slug, c.Timeout, c.Grace, c.Topic, c.Priority, c.Status,
		c.LastPing, c.StartedAt, c.AlertedAt, c.LastBody, c.LastIP, c.LastUA, c.LastEvent, c.LastExit, c.LastDur, c.LastStart, c.LastFail, c.CreatedAt)
	return err
}

func (a *App) fmtT(t int64) string {
	return time.Unix(t, 0).In(a.loc).Format("Jan 2, 2006, 3:04 PM")
}

var kinds = map[string]struct{ title, tags string }{
	"down":  {"%s is DOWN", "rotating_light"},
	"still": {"%s still DOWN", "rotating_light"},
	"fail":  {"%s FAILED", "x"},
	"up":    {"%s is UP", "white_check_mark"},
}

// notify returns true on success. Never logs the topic (it embeds a secret) or the error (it holds the URL).
func (a *App) notify(c *Check, kind, body string) bool {
	topic := c.Topic
	if topic == "" {
		topic = a.ntfyTopic
	}
	req, err := http.NewRequest("POST", a.ntfyURL+"/"+topic, strings.NewReader(body))
	if err != nil {
		log.Printf("ntfy bad request for %s", c.Slug)
		return false
	}
	prio := "default"
	if kind != "up" {
		prio = c.Priority
		if prio == "" {
			prio = "default"
		}
	}
	req.Header.Set("X-Title", fmt.Sprintf(kinds[kind].title, c.Slug))
	req.Header.Set("X-Priority", prio)
	req.Header.Set("X-Tags", kinds[kind].tags)
	res, err := a.hc.Do(req)
	if err != nil {
		log.Printf("ntfy send failed for %s", c.Slug)
		return false
	}
	res.Body.Close()
	if res.StatusCode/100 != 2 {
		log.Printf("ntfy %d for %s", res.StatusCode, c.Slug)
		return false
	}
	return true
}

const usageTmpl = `{NOTE}

Create "{SLUG}" (create=1 is only needed the first time; later pings can omit it):
  curl -fsS "{U}?create=1&timeout=1d&grace=1h"

Events (GET, HEAD or POST; a POST body, first 1 KB, is shown as last_body):
  curl -fsS "{U}"                          success ping
  curl -fsS "{U}/start"                    job started; alert if no finish within grace
  curl -fsS "{U}/fail"                     failed: alert now (/1../255 sets the exit code)
  curl -fsS "{U}/pause"                    no alerts until /resume or the next success
  curl -fsS "{U}/resume"                   un-pause and restart the clock
  curl -fsS --data-binary @out.txt "{U}"   success, attach job output
  curl -fsS -X POST "{U}/delete"           delete the check

Params (on any event; they overwrite stored values, absent ones are kept):
  timeout=1d        expected period, 60s to 365d: 90s 15m 2h 1d 1w or plain seconds
  grace=1h          extra wait before alerting; also max run time after /start
  topic=name        ntfy topic for this check (default: pingwatch)
  priority=urgent   ntfy priority for DOWN: min low default high urgent, or 1-5
  create=1          create the check if it does not exist

Cron example:
  curl -fsS "{U}/start?create=1&timeout=1d&grace=2h"; backup.sh && curl -fsS "{U}" || curl -fsS "{U}/fail"

Overview: {O}/{K}/status   (add ?html for a table with edit, delete and details such as the last ping IP)
`

func usage(origin, key, slug, note string) string {
	return strings.NewReplacer("{NOTE}", note, "{SLUG}", slug, "{U}", origin+"/"+key+"/"+slug, "{O}", origin, "{K}", key).Replace(usageTmpl)
}

type params struct {
	timeout, grace  *int64
	topic, priority *string
}

func parseParams(q url.Values) (p params, errMsg string) {
	for _, k := range []string{"timeout", "grace"} {
		if !q.Has(k) {
			continue
		}
		v, ok := parseDuration(q.Get(k))
		if !ok {
			return p, "bad duration"
		}
		if k == "timeout" {
			p.timeout = &v
		} else {
			p.grace = &v
		}
	}
	if q.Has("topic") {
		v := q.Get("topic")
		if !topicRe.MatchString(v) {
			return p, "bad topic"
		}
		p.topic = &v
	}
	if q.Has("priority") {
		v := q.Get("priority")
		if !prioRe.MatchString(v) {
			return p, "bad priority"
		}
		p.priority = &v
	}
	return p, ""
}

func (p params) apply(c *Check) {
	if p.timeout != nil {
		c.Timeout = *p.timeout
	}
	if p.grace != nil {
		c.Grace = *p.grace
	}
	if p.topic != nil {
		c.Topic = *p.topic
	}
	if p.priority != nil {
		c.Priority = *p.priority
	}
}

// clientIP: CF-Connecting-IP, then first X-Forwarded-For, then the socket peer.
// ponytail: trusts proxy headers unconditionally; fine behind the loopback tunnel, spoofable if LISTEN is public.
func clientIP(r *http.Request) string {
	h, _, _ := net.SplitHostPort(r.RemoteAddr)
	for _, v := range []string{r.Header.Get("CF-Connecting-IP"), strings.TrimSpace(strings.Split(r.Header.Get("X-Forwarded-For"), ",")[0]), h} {
		if ip, err := netip.ParseAddr(v); err == nil {
			return ip.String()
		}
	}
	return ""
}

func text(w http.ResponseWriter, body string, code int) {
	w.WriteHeader(code)
	io.WriteString(w, body)
}

func (a *App) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/favicon.png" || r.URL.Path == "/favicon.ico" {
		w.Header().Set("Content-Type", "image/png")
		w.Header().Set("Cache-Control", "public, max-age=86400")
		w.Write(favicon)
		return
	}
	parts := strings.SplitN(strings.TrimPrefix(r.URL.Path, "/"), "/", 4)
	for len(parts) < 4 {
		parts = append(parts, "")
	}
	key, slugRaw, event, extra := parts[0], parts[1], parts[2], parts[3]
	hk, hp := sha256.Sum256([]byte(key)), sha256.Sum256([]byte(a.key))
	if key == "" || subtle.ConstantTimeCompare(hk[:], hp[:]) != 1 {
		text(w, "not found", 404)
		return
	}
	scheme := "http"
	if r.TLS != nil || r.Header.Get("X-Forwarded-Proto") == "https" {
		scheme = "https"
	}
	origin := scheme + "://" + r.Host
	if slugRaw == "" {
		text(w, usage(origin, key, "<slug>", "pingwatch usage:"), 200)
		return
	}
	if slugRaw == "status" && event == "" {
		a.status(w, r.URL.Query().Has("html"), key)
		return
	}
	slug := strings.ToLower(slugRaw)
	if !slugRe.MatchString(slug) || extra != "" {
		text(w, "bad slug", 400)
		return
	}
	back := func() { http.Redirect(w, r, "/"+key+"/status?html", 303) }

	if event == "body" {
		// Download the stored last_body as a text file.
		a.mu.Lock()
		c, err := a.get(slug)
		a.mu.Unlock()
		if err != nil || c == nil {
			text(w, "not found", 404)
			return
		}
		w.Header().Set("content-type", "text/plain; charset=utf-8")
		w.Header().Set("content-disposition", `attachment; filename="`+slug+`.txt"`)
		io.WriteString(w, c.LastBody)
		return
	}

	if event == "delete" {
		// POST only: GET must stay side-effect free (link prefetchers, crawlers).
		if r.Method != "POST" {
			text(w, "use POST", 405)
			return
		}
		a.mu.Lock()
		_, err := a.db.Exec("DELETE FROM checks WHERE slug = ?", slug)
		a.mu.Unlock()
		if err != nil {
			log.Printf("db: %v", err)
			text(w, "db failed", 500)
			return
		}
		back()
		return
	}

	q := r.URL.Query()
	// The lock is held across ntfy calls: serializes pings, so no double recovery push.
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.now() // after lock: timestamps stay monotonic in processing order
	prev, err := a.get(slug)
	if err != nil {
		log.Printf("db: %v", err)
		text(w, "db failed", 500)
		return
	}
	if prev == nil && event != "edit" && q.Get("create") != "1" {
		text(w, usage(origin, key, slug, fmt.Sprintf("Unknown check %q. Nothing was created.", slug)), 404)
		return
	}

	if event == "edit" {
		// Form from the status page. Blank timeout/grace/topic = keep; topic "-" = reset; priority "" = reset.
		if r.Method != "POST" {
			text(w, "use POST", 405)
			return
		}
		if prev == nil {
			text(w, "not found", 404)
			return
		}
		b, _ := io.ReadAll(io.LimitReader(r.Body, 8192))
		f, _ := url.ParseQuery(string(b))
		for _, k := range []string{"timeout", "grace", "topic"} {
			if f.Get(k) == "" {
				f.Del(k)
			}
		}
		resetTopic := f.Get("topic") == "-"
		if resetTopic {
			f.Del("topic")
		}
		resetPrio := f.Has("priority") && f.Get("priority") == ""
		if resetPrio {
			f.Del("priority")
		}
		p, e := parseParams(f)
		if e != "" {
			text(w, e, 400)
			return
		}
		empty := ""
		if resetTopic {
			p.topic = &empty
		}
		if resetPrio {
			p.priority = &empty
		}
		c := *prev
		p.apply(&c)
		if err := a.put(&c); err != nil {
			log.Printf("db: %v", err)
			text(w, "db failed", 500)
			return
		}
		back()
		return
	}

	code := -1
	if codeRe.MatchString(event) {
		if n, err := strconv.Atoi(event); err == nil {
			code = n
		}
	}
	var kind string
	switch {
	case event == "" || code == 0:
		kind = "ok"
	case event == "start" || event == "pause" || event == "resume":
		kind = event
	case event == "fail" || (code >= 1 && code <= 255):
		kind = "fail"
	default:
		text(w, usage(origin, key, slug, fmt.Sprintf("Unknown event %q.", event)), 400)
		return
	}

	p, e := parseParams(q)
	if e != "" {
		text(w, e, 400)
		return
	}

	// Effective values: stored, then defaults, then this request's params.
	row := &Check{Slug: slug, Timeout: a.defTO, Grace: a.defGrace, Status: "new", CreatedAt: now}
	if prev != nil {
		*row = *prev
	}
	p.apply(row)
	row.LastIP, row.LastEvent = clientIP(r), kind
	row.LastUA = strings.ToValidUTF8(r.UserAgent()[:min(len(r.UserAgent()), 200)], "")

	body := ""
	if (kind == "ok" || kind == "fail") && r.Method != "GET" && r.Method != "HEAD" {
		b, _ := io.ReadAll(io.LimitReader(r.Body, 1024))
		body = string(b)
	}
	wasDown := prev != nil && prev.Status == "down"
	exit := 1
	if code > 0 {
		exit = code
	}
	if kind == "ok" || kind == "fail" {
		row.LastDur, row.LastExit = 0, 0
		if row.StartedAt > 0 {
			row.LastDur = now - row.StartedAt
		}
	}

	// Push first: if ntfy fails, return 500 and write nothing so the caller's retry re-alerts.
	switch kind {
	case "ok":
		if wasDown {
			since := ""
			if prev.LastPing > 0 {
				since = fmt.Sprintf(" Last success %s ago.", ago(now-prev.LastPing))
			}
			if !a.notify(row, "up", "Back up."+since) {
				text(w, "notify failed", 500)
				return
			}
		}
		row.Status, row.LastPing, row.StartedAt, row.LastBody, row.AlertedAt = "up", now, 0, body, 0
	case "fail":
		if !wasDown {
			msg := fmt.Sprintf("Failed with exit code %d.", exit)
			if body != "" {
				msg += "\n" + body
			}
			if !a.notify(row, "fail", msg) {
				text(w, "notify failed", 500)
				return
			}
			row.AlertedAt = now
		}
		row.Status, row.StartedAt, row.LastBody, row.LastExit, row.LastFail = "down", 0, body, int64(exit), now
	case "pause":
		row.Status, row.StartedAt = "paused", 0
	case "resume":
		if prev != nil && prev.Status == "paused" {
			row.Status, row.LastPing, row.StartedAt, row.AlertedAt = "up", now, 0, 0
		}
	case "start":
		row.StartedAt, row.LastStart = now, now
	}

	if err := a.put(row); err != nil {
		log.Printf("db: %v", err)
		text(w, "db failed", 500)
		return
	}
	if q.Has("html") && r.Method == "POST" { // status page button
		back()
		return
	}
	text(w, "OK", 200)
}

func nz(v int64) *int64 {
	if v == 0 {
		return nil
	}
	return &v
}

// set at build time: -ldflags "-X main.version=..."
var version = "dev"

var (
	colors = map[string]string{"up": "#2a2", "late": "#db0", "down": "#d22", "new": "#888", "paused": "#666"}
	prios  = []string{"", "min", "low", "high", "urgent"}
)

func (a *App) status(w http.ResponseWriter, asHTML bool, key string) {
	now := a.now()
	a.mu.Lock()
	cs, err := a.list("1")
	if err != nil {
		a.mu.Unlock()
		log.Printf("db: %v", err)
		text(w, "db failed", 500)
		return
	}
	type row struct {
		Slug        string  `json:"slug"`
		Timeout     int64   `json:"timeout"`
		Grace       int64   `json:"grace"`
		Priority    string  `json:"priority,omitempty"`
		Status      string  `json:"status"`
		LastPing    *int64  `json:"last_ping"`
		StartedAt   *int64  `json:"started_at"`
		AlertedAt   *int64  `json:"alerted_at"`
		LastBody    string  `json:"last_body,omitempty"`
		LastIP      string  `json:"last_ip,omitempty"`
		LastUA      string  `json:"last_ua,omitempty"`
		LastEvent   string  `json:"last_event,omitempty"`
		LastExit    int64   `json:"last_exit,omitempty"`
		LastDur     int64   `json:"last_duration,omitempty"`
		LastStart   *int64  `json:"last_start"`
		LastFail    *int64  `json:"last_fail"`
		CreatedAt   int64   `json:"created_at"`
		CustomTopic bool    `json:"custom_topic"`
		DueAt       *string `json:"due_at"`
		DueLocal    string  `json:"due_local,omitempty"`
	}
	rows := make([]row, len(cs))
	for i, c := range cs {
		r := row{c.Slug, c.Timeout, c.Grace, c.Priority, c.Status, nz(c.LastPing), nz(c.StartedAt), nz(c.AlertedAt),
			c.LastBody, c.LastIP, c.LastUA, c.LastEvent, c.LastExit, c.LastDur, nz(c.LastStart), nz(c.LastFail), c.CreatedAt, c.Topic != "", nil, ""}
		if c.Status == "up" {
			due := c.LastPing + c.Timeout + c.Grace
			iso := time.Unix(due, 0).UTC().Format("2006-01-02T15:04:05.000Z")
			r.DueAt, r.DueLocal = &iso, time.Unix(due, 0).In(a.loc).Format("2006-01-02 15:04:05")
		}
		rows[i] = r
	}
	a.mu.Unlock()

	if !asHTML {
		w.Header().Set("content-type", "application/json")
		json.NewEncoder(w).Encode(rows)
		return
	}
	esc := html.EscapeString
	var b strings.Builder
	b.WriteString(`<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1"><title>pingwatch</title><link rel=icon href=/favicon.png><style>:root{color-scheme:light dark}body{font:14px/1.4 system-ui,sans-serif;margin:0;padding:1.5rem;max-width:1100px;margin-inline:auto}
h1{font-size:1.2rem;margin:0}h1 small{font-weight:400;opacity:.6;font-size:.75em;margin-left:.4em}
.h{display:flex;align-items:baseline;justify-content:space-between;flex-wrap:wrap;gap:.4rem 1rem;margin:0 0 1rem}
.sum{display:flex;flex-wrap:wrap;gap:.4rem 1rem;font-size:.9rem}.sum span{white-space:nowrap;opacity:.85}.sum b{font-weight:600;margin-right:.25em}.sum i{display:inline-block;width:.6em;height:.6em;border-radius:50%;margin-right:.35em}
.c{position:relative;border:1px solid #8884;border-radius:10px;padding:.8rem 1rem;margin-bottom:.7rem;background:#8881}
.i{display:grid;grid-template-columns:13rem 5rem 11rem 15rem 8rem 1fr;gap:.4rem 1rem;align-items:start;margin-bottom:.6rem;padding-right:3rem}.i .n{font-weight:600;font-size:1.05rem;overflow:hidden;text-overflow:ellipsis}
.p{justify-self:start}
.p{color:#fff;border-radius:99px;padding:.1rem .7rem;font-size:.8rem;font-weight:600;text-transform:uppercase}
.m{opacity:.75}.m b{font-weight:500;opacity:.7;margin-right:.3em}
a.b{color:inherit}.b{font-family:ui-monospace,monospace;font-size:.85em;opacity:.7;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
summary{cursor:pointer;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}[open]>summary{white-space:normal;overflow-wrap:anywhere}.n[open]{grid-column:1/-1}details dl{margin:.4rem 0 0;font-weight:400;font-size:.85rem}details dl div{white-space:nowrap;max-width:100%;overflow:hidden;text-overflow:ellipsis}details dt,details dd{display:inline;margin:0}details dt{opacity:.6;margin-right:.4em}details dd{font-family:ui-monospace,monospace;}
.s{display:flex;align-items:center;gap:.8rem;border-top:1px solid #8883;padding-top:.6rem}.s form{display:flex;align-items:center;gap:.4rem .9rem;margin:0}.s form:first-child{flex:1}.s form:last-child{margin-left:auto}
label{display:flex;align-items:center;gap:.4rem;white-space:nowrap}
input,select,button{font:inherit;padding:.3rem .5rem;border:1px solid #8886;border-radius:6px;background:Canvas;color:CanvasText}
input[name=timeout],input[name=grace]{width:5rem}input[name=topic]{width:9rem}
button{cursor:pointer;white-space:nowrap;background:#8882}button:hover{background:#8885}
button.save{background:#27d;border-color:#27d;color:#fff}button.save:hover{background:#16b}
button.del{color:#d22;border-color:#d225}
.s form.z{position:absolute;top:.55rem;right:1rem}
@media(max-width:900px){.i{display:flex;flex-wrap:wrap;gap:.3rem 1rem}.n{flex-basis:100%}.s{flex-wrap:wrap}.s form:first-child{flex-wrap:wrap}}@media(max-width:700px){body{padding:.8rem}.i{padding-right:0}.s form.z{position:static}.s form{flex-direction:column;align-items:stretch}label{display:grid;grid-template-columns:4.5rem 1fr}.s form,label{min-width:0;max-width:100%}.s form:first-child{flex-basis:100%}input,select{font-size:16px;width:auto!important;flex:1;min-width:0}.b{white-space:normal}}</style>`)
	state := func(c row) string {
		// late = up, past its period but still inside grace (no alert sent yet)
		if c.Status == "up" && now > *c.LastPing+c.Timeout {
			return "late"
		}
		return c.Status
	}
	var up, late, down int
	for _, c := range rows {
		switch state(c) {
		case "up":
			up++
		case "late":
			late++
		case "down":
			down++
		}
	}
	fmt.Fprintf(&b, `<div class=h><h1>pingwatch <small>%s</small></h1><div class=sum>`+
		`<span><b>%d</b>total</span>`+
		`<span><i style="background:%s"></i><b>%d</b>online</span>`+
		`<span><i style="background:%s"></i><b>%d</b>late</span>`+
		`<span><i style="background:%s"></i><b>%d</b>offline</span></div></div>`,
		esc(version), len(rows), colors["up"], up, colors["late"], late, colors["down"], down)
	// down/late first, paused last, then newest ping first; slug order breaks ties (stable)
	bad := func(c row) bool { s := state(c); return s == "down" || s == "late" }
	lp := func(c row) int64 {
		if c.LastPing == nil {
			return 0
		}
		return *c.LastPing
	}
	sort.SliceStable(rows, func(i, j int) bool {
		if pi, pj := rows[i].Status == "paused", rows[j].Status == "paused"; pi != pj {
			return pj
		}
		if bi, bj := bad(rows[i]), bad(rows[j]); bi != bj {
			return bi
		}
		return lp(rows[i]) > lp(rows[j])
	})
	for _, c := range rows {
		act := "/" + esc(key) + "/" + esc(c.Slug)
		state := state(c)
		last, run, due := "-", "", "-"
		if c.LastPing != nil {
			last = ago(now-*c.LastPing) + " ago"
		}
		if c.StartedAt != nil {
			run = "running " + ago(now-*c.StartedAt)
		}
		if c.DueLocal != "" {
			due = esc(c.DueLocal)
		}
		body := ""
		opts := ""
		list := prios
		cur := c.Priority
		if cur == "default" { // same as blank
			cur = ""
		}
		if cur != "" && !contains(prios, cur) {
			list = append(append([]string{}, prios...), cur)
		}
		for _, o := range list {
			sel, label := "", o
			if o == cur {
				sel = " selected"
			}
			if o == "" {
				label = "default"
			}
			opts += fmt.Sprintf(`<option value="%s"%s>%s</option>`, esc(o), sel, esc(label))
		}
		ph := "default"
		if c.CustomTopic {
			ph = "custom (blank=keep, -=reset)"
		}
		at := func(t *int64) string {
			if t == nil {
				return "-"
			}
			return a.fmtT(*t) + " (" + ago(now-*t) + " ago)"
		}
		ev := orDash(c.LastEvent)
		if c.LastEvent == "fail" {
			ev += fmt.Sprintf(" (exit %d)", c.LastExit)
		}
		d := "-"
		if c.LastDur > 0 {
			d = ago(c.LastDur)
		}
		det := ""
		for _, kv := range [][2]string{{"ip", orDash(c.LastIP)}, {"user-agent", orDash(c.LastUA)}, {"last event", ev},
			{"run time", d}, {"last start", at(c.LastStart)}, {"last failure", at(c.LastFail)}} {
			det += "<div><dt>" + kv[0] + ":<dd>" + esc(kv[1]) + "</div>"
		}
		pz := `<button title="Pause: no alerts until resumed or the next success ping" aria-label=Pause><svg width=12 height=12 viewBox="0 0 12 12" fill=currentColor style="display:block"><rect x=1.5 y=1 width=3 height=10 rx=.6 /><rect x=7.5 y=1 width=3 height=10 rx=.6 /></svg></button>`
		act2 := act + "/pause?html"
		if c.Status == "paused" {
			pz = `<button title="Resume: un-pause and restart the clock" aria-label=Resume><svg width=12 height=12 viewBox="0 0 12 12" fill=currentColor style="display:block"><path d="M2.5 1 10.5 6 2.5 11z" /></svg></button>`
			act2 = act + "/resume?html"
		}
		run = `<span class=m>` + run + `</span>`
		if c.LastBody != "" {
			body = `<a class=b href="` + act + `/body" download title="` + esc(c.LastBody) + `">data</a>`
		} else {
			body = `<span class=b></span>`
		}
		fmt.Fprintf(&b, `<div class=c><div class=i><details class=n><summary title="%s">%s</summary><dl>%s</dl></details><span class=p style="background:%s">%s</span>`+
			`<span class=m><b>last ping</b>%s</span><span class=m><b>due</b>%s</span>%s%s</div>`+
			`<div class=s><form method=post action="%s/edit">`+
			`<label>every <input name=timeout value="%s"></label><label>grace <input name=grace value="%s"></label>`+
			`<label>priority <select name=priority>%s</select></label><label>topic <input name=topic placeholder="%s"></label>`+
			`<button class=save>Save</button></form>`+
			`<form class=z method=post action="%s">%s</form>`+
			`<form method=post action="%s/delete" onsubmit="return confirm('Delete %s?')"><button class=del>Delete</button></form></div></div>`,
			esc(c.Slug), esc(c.Slug), det, colors[state], state, last, due, run, body,
			act, dur(c.Timeout), dur(c.Grace), opts, ph, act2, pz, act, esc(c.Slug))
	}
	// ponytail: polls every 10s, re-fetches whole page; add SSE only if many checks or sub-second updates needed
	b.WriteString(`<script>let d=0;addEventListener("input",()=>d=1);setInterval(async()=>{` +
		`if(d||document.hidden||document.querySelector("details[open]")||document.activeElement.closest("form"))return;` +
		`try{const r=await fetch(location.href,{cache:"no-store"});if(!r.ok)return;` +
		`const t=new DOMParser().parseFromString(await r.text(),"text/html");` +
		`if(!d&&!document.activeElement.closest("form"))document.body.replaceChildren(...t.body.childNodes)}catch(e){}},10000)</script>`)
	w.Header().Set("content-type", "text/html; charset=utf-8")
	w.Header().Set("cache-control", "no-store")
	io.WriteString(w, b.String())
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func contains(l []string, s string) bool {
	for _, v := range l {
		if v == s {
			return true
		}
	}
	return false
}

// cron runs once a minute: alerts late/overdue checks and re-alerts checks that stay down.
func (a *App) cron() {
	now := a.now()
	if a.watchdog != "" {
		go func() {
			if res, err := a.hc.Get(a.watchdog); err == nil {
				res.Body.Close()
			}
		}()
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	cs, err := a.list("status != 'paused'")
	if err != nil {
		log.Printf("db: %v", err)
		return
	}
	for _, c := range cs {
		var kind, msg string
		switch {
		case c.Status == "down":
			if a.realert == 0 || c.AlertedAt+a.realert >= now {
				continue
			}
			kind, msg = "still", "Still down. Never succeeded."
			if c.LastPing > 0 {
				msg = fmt.Sprintf("Still down. Last success %s (%s ago).", a.fmtT(c.LastPing), ago(now-c.LastPing))
			}
			if c.LastBody != "" {
				msg += "\n" + c.LastBody
			}
		case c.Status == "up" && c.LastPing+c.Timeout+c.Grace < now:
			kind = "down"
			msg = fmt.Sprintf("Late. Last ping %s (%s ago). Expected every %s + %s grace.",
				a.fmtT(c.LastPing), ago(now-c.LastPing), dur(c.Timeout), dur(c.Grace))
		case (c.Status == "up" || c.Status == "new") && c.StartedAt > 0 && c.StartedAt+c.Grace < now:
			kind = "down"
			msg = fmt.Sprintf("Started %s, no finish within %s grace.", a.fmtT(c.StartedAt), dur(c.Grace))
		default:
			continue
		}
		if !a.notify(c, kind, msg) {
			continue // retry next minute
		}
		c.Status, c.AlertedAt = "down", now
		if kind == "down" {
			c.StartedAt, c.LastFail = 0, now
		}
		if err := a.put(c); err != nil {
			log.Printf("db: %v", err) // alert resent next minute
		}
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envDur(k, def string) int64 {
	v := env(k, def)
	if v == "0" && k == "REALERT_EVERY" {
		return 0
	}
	s, ok := parseDuration(v)
	if !ok {
		log.Fatalf("bad %s", k)
	}
	return s
}

func main() {
	a, err := newApp(env("DATA", "/var/lib/pingwatch/checks.db"))
	if err != nil {
		log.Fatal(err)
	}
	if a.key = os.Getenv("PING_KEY"); a.key == "" {
		log.Fatal("PING_KEY required (openssl rand -hex 16)")
	}
	a.ntfyURL = strings.TrimRight(env("NTFY_URL", "https://ntfy.sh"), "/")
	a.ntfyTopic = env("NTFY_TOPIC", "pingwatch")
	a.watchdog = os.Getenv("HC_WATCHDOG_URL")
	a.defTO, a.defGrace, a.realert = envDur("DEFAULT_TIMEOUT", "1d"), envDur("DEFAULT_GRACE", "1h"), envDur("REALERT_EVERY", "0")
	if a.loc, err = time.LoadLocation(env("TZ", "UTC")); err != nil {
		log.Fatal(err)
	}
	go func() {
		a.cron()
		for range time.Tick(time.Minute) {
			a.cron()
		}
	}()
	srv := &http.Server{
		Addr: env("LISTEN", "127.0.0.1:5179"), Handler: a,
		ReadTimeout: 10 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second,
	}
	log.Fatal(srv.ListenAndServe())
}
