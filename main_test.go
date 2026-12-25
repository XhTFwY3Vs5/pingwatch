package main

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

type env2 struct {
	t      *testing.T
	a      *App
	now    int64
	pushes []string // "X-Title|X-Priority|topic|body"
	status int      // ntfy reply code
	file   string
	url    string
}

func setup(t *testing.T) *env2 {
	e := &env2{t: t, now: 1_000_000, status: 200}
	ntfy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		buf := new(strings.Builder)
		b := make([]byte, 4096)
		n, _ := r.Body.Read(b)
		buf.Write(b[:n])
		if e.status == 200 {
			e.pushes = append(e.pushes, r.Header.Get("X-Title")+"|"+r.Header.Get("X-Priority")+"|"+r.URL.Path[1:]+"|"+buf.String())
		}
		w.WriteHeader(e.status)
	}))
	t.Cleanup(ntfy.Close)
	e.file, e.url = filepath.Join(t.TempDir(), "checks.db"), ntfy.URL
	e.open()
	t.Cleanup(func() { e.a.db.Close() })
	return e
}

func (e *env2) open() {
	a, err := newApp(e.file)
	if err != nil {
		e.t.Fatal(err)
	}
	a.key, a.ntfyURL, a.now = "k", e.url, func() int64 { return e.now }
	e.a = a
}

func (e *env2) chk(slug string) *Check {
	e.t.Helper()
	c, err := e.a.get(slug)
	if err != nil {
		e.t.Fatal(err)
	}
	return c
}

func (e *env2) count() int {
	var n int
	if err := e.a.db.QueryRow("SELECT count(*) FROM checks").Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func (e *env2) do(method, path string) (int, string) {
	rec := httptest.NewRecorder()
	e.a.ServeHTTP(rec, httptest.NewRequest(method, path, nil))
	return rec.Code, rec.Body.String()
}

func (e *env2) want(code int, method, path string) string {
	e.t.Helper()
	c, b := e.do(method, path)
	if c != code {
		e.t.Fatalf("%s %s = %d (%s), want %d", method, path, c, b, code)
	}
	return b
}

func TestParseDuration(t *testing.T) {
	for in, want := range map[string]int64{"60": 60, "90s": 90, "1m": 60, "2h": 7200, "1d": 86400, "1w": 604800} {
		if got, ok := parseDuration(in); !ok || got != want {
			t.Errorf("%s = %d,%v", in, got, ok)
		}
	}
	for _, in := range []string{"30", "0", "abc", "400d", "", "99999999999999999999w"} {
		if _, ok := parseDuration(in); ok {
			t.Errorf("%q accepted", in)
		}
	}
}

func TestAgoDays(t *testing.T) {
	for seconds, want := range map[int64]string{86400 - 1: "24h", 86400: "1d", 36 * 3600: "2d"} {
		if got := ago(seconds); got != want {
			t.Errorf("ago(%d) = %q, want %q", seconds, got, want)
		}
	}
}

func TestLifecycle(t *testing.T) {
	e := setup(t)
	e.want(404, "GET", "/wrong/x?create=1")
	e.want(404, "GET", "/k/x") // unknown, no create
	e.want(400, "GET", "/k/x?create=1&timeout=5")
	e.want(400, "GET", "/k/x?create=1&priority=loud")
	e.want(400, "GET", "/k/Bad%20Slug?create=1")
	if e.count() != 0 {
		t.Fatal("rejected requests wrote rows")
	}

	e.want(200, "GET", "/k/job?create=1&timeout=1h&grace=10m&topic=t1&priority=urgent")
	e.a.cron()
	e.now += 3600 + 599
	e.a.cron()
	if len(e.pushes) != 0 {
		t.Fatalf("early push: %v", e.pushes)
	}
	e.now += 2
	e.a.cron()
	e.a.cron() // no second push
	if len(e.pushes) != 1 || !strings.HasPrefix(e.pushes[0], "job is DOWN|urgent|t1|Late.") {
		t.Fatalf("pushes: %v", e.pushes)
	}
	e.want(200, "GET", "/k/job") // recovery, params kept
	if len(e.pushes) != 2 || !strings.HasPrefix(e.pushes[1], "job is UP|default|t1|") {
		t.Fatalf("pushes: %v", e.pushes)
	}
	if c := e.chk("job"); c.Status != "up" || c.Timeout != 3600 {
		t.Fatalf("%+v", c)
	}

	e.want(200, "GET", "/k/job/3")
	e.want(200, "GET", "/k/job/fail") // already down: no new push
	if len(e.pushes) != 3 || !strings.Contains(e.pushes[2], "exit code 3") {
		t.Fatalf("pushes: %v", e.pushes)
	}
}

func TestStartNoFinishAndNotifyFailure(t *testing.T) {
	e := setup(t)
	e.want(200, "GET", "/k/j/start?create=1&grace=5m&timeout=1d")
	e.now += 301
	e.status = 500
	e.a.cron()
	if e.chk("j").Status != "new" {
		t.Fatal("marked down despite ntfy failure")
	}
	e.status = 200
	e.a.cron()
	if len(e.pushes) != 1 || e.chk("j").Status != "down" {
		t.Fatalf("pushes: %v", e.pushes)
	}
	e.status = 500
	e.want(500, "GET", "/k/j") // recovery push fails: nothing written
	if e.chk("j").Status != "down" {
		t.Fatal("state changed on failed recovery push")
	}
}

func TestPauseAndPersist(t *testing.T) {
	e := setup(t)
	e.want(200, "GET", "/k/j?create=1&timeout=1m&grace=1m")
	e.want(200, "GET", "/k/j/pause")
	e.now += 99999
	e.a.cron()
	if len(e.pushes) != 0 {
		t.Fatal("paused check alerted")
	}
	e.a.db.Close()
	e.open()
	if c := e.chk("j"); c == nil || c.Status != "paused" {
		t.Fatalf("reload: %+v", c)
	}
	if out := e.want(200, "GET", "/k/status"); strings.Contains(out, "t1") || !strings.Contains(out, `"slug":"j"`) {
		t.Fatal(out)
	}
	e.want(200, "GET", "/k/status?html")
	e.want(405, "GET", "/k/j/delete")
	e.want(303, "POST", "/k/j/delete")
	if e.count() != 0 {
		t.Fatal("not deleted")
	}
}

func TestLastIP(t *testing.T) {
	e := setup(t)
	req := func(path, remote, hdr string) {
		r := httptest.NewRequest("GET", path, nil)
		r.RemoteAddr = remote
		if hdr != "" {
			r.Header.Set("X-Forwarded-For", hdr)
		}
		e.a.ServeHTTP(httptest.NewRecorder(), r)
	}
	req("/k/j?create=1", "10.0.0.1:5555", "")
	if ip := e.chk("j").LastIP; ip != "10.0.0.1" {
		t.Fatal(ip)
	}
	req("/k/j", "127.0.0.1:1", "2001:db8::1, 10.9.9.9")
	if ip := e.chk("j").LastIP; ip != "2001:db8::1" {
		t.Fatal(ip)
	}
	req("/k/j", "127.0.0.1:1", "junk")
	if ip := e.chk("j").LastIP; ip != "127.0.0.1" {
		t.Fatal(ip)
	}
	if out := e.want(200, "GET", "/k/status?html"); !strings.Contains(out, "<dt>ip:<dd>127.0.0.1") || !strings.Contains(out, "127.0.0.1") {
		t.Fatal(out)
	}
}

func TestDetails(t *testing.T) {
	e := setup(t)
	e.want(200, "GET", "/k/j?create=1")
	e.want(200, "GET", "/k/j/start")
	e.now += 42
	e.want(200, "GET", "/k/j/7")
	c := e.chk("j")
	if c.LastEvent != "fail" || c.LastExit != 7 || c.LastDur != 42 || c.LastStart != 1_000_000 || c.LastFail != e.now {
		t.Fatalf("%+v", c)
	}
	e.want(200, "GET", "/k/j")
	if c = e.chk("j"); c.LastEvent != "ok" || c.LastExit != 0 || c.LastDur != 0 || c.LastFail != 1_000_042 {
		t.Fatalf("%+v", c)
	}
	e.now += 99999
	e.a.cron()
	if c = e.chk("j"); c.LastFail != e.now {
		t.Fatalf("%+v", c)
	}
	// old schema upgrades in place
	e.a.db.Close()
	e.a.db = nil
	e.file = filepath.Join(t.TempDir(), "old.db")
	e.open()
	e.a.db.Exec("DROP TABLE checks")
	e.a.db.Exec(`CREATE TABLE checks (slug TEXT PRIMARY KEY, timeout INTEGER NOT NULL, grace INTEGER NOT NULL, topic TEXT NOT NULL DEFAULT '', priority TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'new', last_ping INTEGER NOT NULL DEFAULT 0, started_at INTEGER NOT NULL DEFAULT 0, alerted_at INTEGER NOT NULL DEFAULT 0, last_body TEXT NOT NULL DEFAULT '', created_at INTEGER NOT NULL) STRICT`)
	e.a.db.Exec(`INSERT INTO checks (slug,timeout,grace,created_at) VALUES ('o',60,60,1)`)
	e.a.db.Close()
	e.open()
	if c = e.chk("o"); c == nil || c.LastFail != 0 {
		t.Fatalf("%+v", c)
	}
	if out := e.want(200, "GET", "/k/status?html"); !strings.Contains(out, "<dt>run time:<dd>-") {
		t.Fatal(out)
	}
}

func TestStatusCounts(t *testing.T) {
	e := setup(t)
	e.want(200, "GET", "/k/up1?create=1&timeout=10m&grace=10m")
	e.want(200, "GET", "/k/up2?create=1&timeout=10m&grace=10m")
	e.want(200, "GET", "/k/late1?create=1&timeout=1m&grace=10m")
	e.want(200, "GET", "/k/down1/fail?create=1")
	e.want(200, "GET", "/k/paused1?create=1")
	e.want(200, "GET", "/k/paused1/pause")
	e.want(200, "GET", "/k/new1/start?create=1")
	e.now += 120
	out := e.want(200, "GET", "/k/status?html")
	for _, want := range []string{"<b>6</b>total", "<b>2</b>online", "<b>1</b>late", "<b>1</b>offline"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in status html", want)
		}
	}
}
