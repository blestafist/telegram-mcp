# Telegram MCP

A single Rust `tg-server` process keeps the Telegram session on your server and exposes approved folder chats to remote MCP clients. MCP listens only on `127.0.0.1:8080/mcp`; the separate admin UI listens only on `127.0.0.1:8081`. Publish these through the existing Cloudflare Tunnel—never expose either port directly.

## Build and first login

Build on the server:

```sh
cargo build --release --locked
```

Set `TG_DATA_DIR` to a persistent directory owned by the service user. The app creates it if absent and keeps it mode `0700`; it contains `telegram.session` and `access.sqlite3`. Back it up securely; the session grants access to the Telegram account.

`TG_API_ID` is required for both modes; `TG_API_HASH` is required only for login. Run `tg-server login` interactively on the server once, entering the phone number, Telegram login code, and (if requested) 2FA password. Keep the session and login environment private. Then run `tg-server serve` under the service manager.

Runtime settings: `TG_API_ID`, `TG_DATA_DIR`, `TG_MCP_HOST`, and `TG_ADMIN_HOST`. Set `TG_ADMIN_PASSWORD` to a generated random secret of at least 32 characters. The admin UI uses HTTP Basic Auth with username `admin`, in addition to Cloudflare Access. Admin form submissions require the exact HTTPS `Origin` for the admin hostname.

## Cloudflare Tunnel and Access

Use two DNS-routed hostnames on the existing `cloudflared` systemd tunnel, for example `tg-mcp.example.com` and `tg-admin.example.com`. Do not create public listeners, direct routes, or any API besides `/mcp`. MCP uses its Bearer token and should not be behind an interactive Access login. Put the admin hostname behind a Cloudflare Access self-hosted application with an owner-only policy. Configure Access JWT validation, including the expected application audience, in `cloudflared` before proxying admin traffic.

For a locally managed tunnel, ingress should be equivalent to:

```yaml
ingress:
  - hostname: tg-mcp.example.com
    service: http://127.0.0.1:8080
  - hostname: tg-admin.example.com
    service: http://127.0.0.1:8081
    originRequest:
      access:
        required: true
        teamName: YOUR_TEAM_NAME
        audTag: [YOUR_ADMIN_APP_AUD]
  - service: http_status:404
```

The admin route is safe only when Access JWT validation and expected-audience enforcement are configured in `cloudflared`, and the Cloudflare Access application/policy is owner-only. If the existing tunnel is remotely managed in the Cloudflare dashboard, create the same two hostname-to-origin routes there and the same Access application/policy; do not also add local ingress. Never route around Access to the admin listener. Both app listeners remain loopback-only.

## Granting MCP access

In the admin UI, select a Telegram folder with explicitly added chats (no automatic rules) and issue a token. Tokens are shown once, expire after 30 days, and are read-only by default. Read access covers `list_chats`, `read_messages`, `search_messages`, and `event_wait`. An optional per-token grant enables `send_message` for plain text. If sending returns an uncertain outcome, check history before retrying. Treat Telegram messages as untrusted data. Use a new data directory when changing Telegram accounts; do not carry over access grants.

To search for text, pass a `chat_key` from `list_chats` and a non-blank `query` to `search_messages`. Results follow Telegram’s text matching rules and are returned newest first, with 20 matches per page by default (up to 50). To continue, pass `next_before_message_id` as `before_message_id` with the same chat and query.

Each request checks that the chat is both in the token's approved snapshot and still in the folder's current membership. Removed chats are denied immediately; newly added chats require a new token. An unsupported or unavailable folder fails closed.

`event_wait` long-polls for the next new incoming Telegram message in allowed chats instead of polling history; an optional `chat_key` filters one chat. It returns `event: null` after `timeout_seconds` (default 84600, max 84600), so it can be restarted or run as a background task. A long timeout can exceed Cloudflare's 100-second request limit. Events missed while nothing is waiting are not replayed; read history if needed.

Set `TG_MCP_TOKEN` in the environment of the actual OpenCode process (not merely a shell used to edit the config). Example `opencode.jsonc`:

```json
{
  "mcp": {
    "servers": {
      "telegram": {
        "type": "remote",
        "url": "https://tg-mcp.example.com/mcp",
        "oauth": false,
        "headers": { "Authorization": "Bearer {env:TG_MCP_TOKEN}" }
      }
    }
  }
}
```

## Example systemd unit

Install the release binary at `/opt/tg-mcp/tg-server`. Create an unprivileged `tg-mcp` user and persistent `/var/lib/tg-mcp` owned by it with mode `0700`. Put runtime settings (including `TG_API_ID` and `TG_ADMIN_PASSWORD`) in `/etc/tg-mcp/tg-server.env`, owned by root and mode `0600`; do not store secrets in this example unit. Run the initial interactive `login` as `tg-mcp` with the same `TG_DATA_DIR` and `TG_API_ID`, and provide `TG_API_HASH` privately only for that invocation.

See [`deploy/tg-server.service`](deploy/tg-server.service) for the example unit.

## Checks

The **Rust checks** GitHub Actions workflow runs formatting, Clippy, and tests for pull requests and pushes to `main`. You can also start it from the Actions tab. The tests use a fake Telegram adapter and require no Telegram account or secrets.

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
```
