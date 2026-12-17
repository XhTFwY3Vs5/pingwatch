<p align="center"><img src="assets/logo.png" alt="pingwatch logo" width="160"></p>

# pingwatch

Dead-man switch for cron jobs. Late or failed ping sends an ntfy push. Single static Go binary, stdlib only,
~20 MB RAM, state in SQLite (pure Go driver, no CGO). Built for a 128 MB Alpine micro VM behind a Cloudflare tunnel.

## Quick start

    git clone https://github.com/XhTFwY3Vs5/pingwatch && cd pingwatch
    cp .env.example .env        # set PING_KEY (openssl rand -hex 16); DATA=./checks.db for local runs
    . ./.env                    # lines are `export`ed, so the binary sees them
    go run .

Then ping it:

    curl "http://127.0.0.1:5179/$PING_KEY/backup?create=1&timeout=1d"
    curl "http://127.0.0.1:5179/$PING_KEY/status?html"

## Install

Download `pingwatch-linux-amd64` (or `-arm64`) and `pingwatch.openrc` from the
[releases page](https://github.com/XhTFwY3Vs5/pingwatch/releases), check against `SHA256SUMS`, then:

    install -m755 pingwatch-linux-amd64 /usr/local/bin/pingwatch

Or build it yourself:

    go test ./...
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o pingwatch .
    scp pingwatch vm:/usr/local/bin/

Release: `git tag v0.1.0 && git push --tags` (GitHub Actions builds and publishes the binaries).

On the VM (Alpine):

    apk add ca-certificates
    adduser -S -H pingwatch; mkdir -p /var/lib/pingwatch; chown pingwatch /var/lib/pingwatch
    install -m755 pingwatch.openrc /etc/init.d/pingwatch
    echo 'PING_KEY=<openssl rand -hex 16>
    NTFY_URL=https://ntfy.example.com
    TZ=America/Chicago' > /etc/conf.d/pingwatch; chmod 600 /etc/conf.d/pingwatch
    rc-update add pingwatch; rc-service pingwatch start

Cloudflare tunnel: point a public hostname at `http://127.0.0.1:5179`. The app trusts `X-Forwarded-Proto` only to print `https` URLs in usage text.

## Config (env)

| Var | Default | |
|---|---|---|
| `PING_KEY` | required | secret path segment |
| `NTFY_URL` | `https://ntfy.sh` | |
| `NTFY_TOPIC` | `pingwatch` | default topic; the topic is the secret on a public ntfy |
| `TZ` | `UTC` | for times in alerts |
| `DEFAULT_TIMEOUT` / `DEFAULT_GRACE` | `1d` / `1h` | |
| `REALERT_EVERY` | `0` | re-alert interval; `0` = alert once |
| `HC_WATCHDOG_URL` | unset | pinged every minute; watch the watcher on healthchecks.io |
| `LISTEN` | `127.0.0.1:5179` | |
| `DATA` | `/var/lib/pingwatch/checks.db` | |

## URL

`https://<host>/<PING_KEY>/<slug>[/start|/fail|/pause|/resume|/0..255][?create=1&timeout=1d&grace=1h&topic=..&priority=..]`

Unknown slug: 404 plus usage; nothing is created without `create=1`. `/<PING_KEY>/` prints generic usage.
Durations: seconds or `s|m|h|d|w`, 60 s to 365 d. Params overwrite stored values; absent ones keep them.
`/<PING_KEY>/status` is JSON; add `?html` for a table with edit, delete and a click-to-expand slug showing details. JSON also has `last_ip` (`CF-Connecting-IP`, else `X-Forwarded-For`, else the socket peer), `last_ua`, `last_event`, `last_exit`, `last_duration` (/start to finish), `last_start` and `last_fail`.

## Notes

- Single VM = single point of failure. Set `HC_WATCHDOG_URL`.
- Overdue checks alert on the first tick after a restart.
- Backup: `sqlite3 /var/lib/pingwatch/checks.db ".backup /tmp/b.db"` (WAL mode: do not just copy the `.db` file).
- Inspect: `sqlite3 /var/lib/pingwatch/checks.db "SELECT slug,status FROM checks"` (`apk add sqlite`).

## License

[GNU General Public License v3.0 only](LICENSE) (`GPL-3.0-only`).
