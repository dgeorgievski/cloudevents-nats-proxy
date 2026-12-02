# Conn-lingering diagnostics (2026-12-01)

## CONFIRMED root cause
POST with a BODY to a sink that blocks on `<-r.Context().Done()` (never reads body, never responds):
- Client `http.Client.Timeout` fires → request canceled → **persistConn returned to idle pool (TCP stays open)**.
- Server handler stays blocked forever → `runtime.NumGoroutine()` stays high.
- `DisableKeepAlives`, `SetCloseConnection(true)`, `req.Close=true`, and `CloseIdleConnections()` ALL FAIL to release it.
- `exits=0` even after `CloseIdleConnections()` + 1.5s.
- Confirmed with BOTH resty AND plain `http.Client` → it's a net/http behavior, not resty.
- Bodyless POST unwinds cleanly (connection closed on timeout). Only BODY requests wedge.

## Test timing (pool_test.go:224-307)
- Line 282: `Drain(ctx)` ctx=8s
- Line 283: `time.Sleep(300ms)`
- Line 284/297: FAIL if NumGoroutine() > base+10 (must unwind within 300ms of Drain)
- Line 300: Close()
- Line 304: waitFor(2s) for NumGoroutine() <= base+10

## Implication
Drain must close connections within ~300ms so the in-process server handlers unblock.
IdleConnTimeout=30s is far too long; connections won't reap in time.
CloseIdleConnections() is a no-op here (persistConns not reachable in idle pool on timeout for body requests).

## CloseIdleConnections confirmed NO-OP here
Even with http.Client.CloseIdleConnections() + 200ms, excess stays 64, exits stays 0.
So the persistConns are NOT reachable in the idle pool on timeout for body requests (they're stuck in readLoop on the socket), and CloseIdleConnections skips them.
