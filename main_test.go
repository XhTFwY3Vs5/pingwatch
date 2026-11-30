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
	a, err := newApp(filepath.Join(t.TempDir(), "checks.json"))
	if err != nil {
		t.Fatal(err)
	}
	a.key, a.ntfyURL, a.now = "k", ntfy.URL, func() int64 { return e.now }
	e.a = a
	return e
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

func TestLifecycle(t *testing.T) {
	e := setup(t)
	e.want(404, "GET", "/wrong/x?create=1")
	e.want(404, "GET", "/k/x") // unknown, no create
	e.want(400, "GET", "/k/x?create=1&timeout=5")
	e.want(400, "GET", "/k/x?create=1&priority=loud")
	e.want(400, "GET", "/k/Bad%20Slug?create=1")
	if len(e.a.checks) != 0 {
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
	if c := e.a.checks["job"]; c.Status != "up" || c.Timeout != 3600 {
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
	if e.a.checks["j"].Status != "new" {
		t.Fatal("marked down despite ntfy failure")
	}
	e.status = 200
	e.a.cron()
	if len(e.pushes) != 1 || e.a.checks["j"].Status != "down" {
		t.Fatalf("pushes: %v", e.pushes)
	}
	e.status = 500
	e.want(500, "GET", "/k/j") // recovery push fails: nothing written
	if e.a.checks["j"].Status != "down" {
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
	b, err := newApp(e.a.file)
	if err != nil || b.checks["j"] == nil || b.checks["j"].Status != "paused" {
		t.Fatalf("reload: %v %+v", err, b.checks["j"])
	}
	if out := e.want(200, "GET", "/k/status"); strings.Contains(out, "t1") || !strings.Contains(out, `"slug":"j"`) {
		t.Fatal(out)
	}
	e.want(200, "GET", "/k/status?html")
	e.want(405, "GET", "/k/j/delete")
	e.want(303, "POST", "/k/j/delete")
	if len(e.a.checks) != 0 {
		t.Fatal("not deleted")
	}
}
