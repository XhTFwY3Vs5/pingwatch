# pingwatch

Dead-man switch for cron jobs. Late or failed ping sends an ntfy push. Single static Go binary, stdlib only,
~10 MB RAM, state in one JSON file. Built for a 128 MB Alpine micro VM behind a Cloudflare tunnel.
Same URL scheme as [pingwatch-cloudflare](https://github.com/XhTFwY3Vs5/pingwatch-cloudflare), no data migration (checks auto-create).

## Build and install

    go test ./...
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o pingwatch .
    scp pingwatch vm:/usr/local/bin/

On the VM (Alpine):

    apk add ca-certificates
    adduser -S -H pingwatch; mkdir -p /var/lib/pingwatch; chown pingwatch /var/lib/pingwatch
    # copy openrc/pingwatch to /etc/init.d/ (chmod +x)
    echo 'PING_KEY=<openssl rand -hex 16>
    NTFY_URL=https://ntfy.example.com
    TZ=America/Chicago' > /etc/conf.d/pingwatch; chmod 600 /etc/conf.d/pingwatch
    rc-update add pingwatch; rc-service pingwatch start

Cloudflare tunnel: point a public hostname at `http://127.0.0.1:8080`. The app trusts `X-Forwarded-Proto` only to print `https` URLs in usage text.

## Config (env)

| Var | Default | |
|---|---|---|
| `PING_KEY` | required | secret path segment |
| `NTFY_URL` | `https://ntfy.sh` | |
| `NTFY_TOPIC` | `pingwatch` | default topic; the topic is the secret on a public ntfy |
| `TZ` | `UTC` | for times in alerts |
| `DEFAULT_TIMEOUT` / `DEFAULT_GRACE` | `1d` / `1h` | |
| `REALERT_EVERY` | `6h` | `0` = alert once |
| `HC_WATCHDOG_URL` | unset | pinged every minute; watch the watcher on healthchecks.io |
| `LISTEN` | `127.0.0.1:8080` | |
| `DATA` | `/var/lib/pingwatch/checks.json` | |

## URL

`https://<host>/<PING_KEY>/<slug>[/start|/fail|/pause|/resume|/0..255][?create=1&timeout=1d&grace=1h&topic=..&priority=..]`

Unknown slug: 404 plus usage; nothing is created without `create=1`. `/<PING_KEY>/` prints generic usage.
Durations: seconds or `s|m|h|d|w`, 60 s to 365 d. Params overwrite stored values; absent ones keep them.
`/<PING_KEY>/status` is JSON; add `?html` for a table with edit and delete.

## Notes

- Single VM = single point of failure. Set `HC_WATCHDOG_URL`.
- Overdue checks alert on the first tick after a restart.
- Backup = copy `checks.json`.
