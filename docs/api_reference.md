# API Reference

## Coordinator API

### `register_worker(worker_id, host, port, city) → dict`
Register a new worker node with the coordinator.

### `submit_donation(donor_id, food_type, quantity_kg, city, expiry_hours, token) → dict`
Submit a food donation. Requires valid auth token.

**Returns**: `{success, donation_id, worker_id}` or `{success: false, error}`

### `match_donation(donation_id, recipient_id) → dict`
Match a pending donation to a recipient.

### `initiate_election(challenger_id) → dict`
Trigger Bully Algorithm election. Returns `{result: "win"|"yield", ...}`.

### `heartbeat_from_worker(worker_id) → dict`
Worker health ping. Updates last-seen timestamp.

### `get_status() → dict`
Returns full system status: workers, donations, stats, MQ size.

---

## Security API

### `login(user_id, password, ip) → dict`
Authenticate and receive token. Enforces rate limiting and lockout.

### `verify_token(token) → bool`
Check token signature and expiry.

### `check_permission(token, permission) → bool`
RBAC: check if token's role has the given permission.

### `revoke_token(token)`
Invalidate a token (logout).

### `sign_message(message: dict) → str`
Create HMAC-SHA256 signature for a message.

### `verify_message(message, signature) → bool`
Verify message integrity.

### `encrypt_field(plaintext) → str` / `decrypt_field(ciphertext) → str`
Field-level encryption/decryption for PII data.

### `get_audit_log(limit) → list`
Return last N audit log entries.

### `get_security_report() → dict`
Summary: active tokens, locked accounts, event counts, mitigations.

---

## Worker Node API

### `receive_donation(donation_id, donor_id, food_type, quantity_kg, expiry_time) → dict`
Accept donation task from coordinator. Inserts into priority heap.

### `register_recipient(recipient_id, food_types, max_quantity_kg, priority) → dict`
Register a recipient pickup request.

### `get_status() → dict`
Returns worker stats: pending donations, matches, thread counts.

---

## Message Queue API

### `enqueue(payload, msg_type, priority, block) → bool`
Add message. Priority: "HIGH", "NORMAL", "LOW".

### `dequeue(timeout) → Message | None`
Remove and return next message. Blocks until available.

### `register_handler(msg_type, handler)`
Register callback for a message type.

### `process_loop()`
Background thread: drain queue and dispatch to handlers.

### `get_stats() → dict`
Queue metrics: enqueued, dequeued, processed, failed, DLQ count.

---

## Web Dashboard API (Flask)

| Endpoint | Method | Description |
|---|---|---|
| `GET /` | GET | Web dashboard UI |
| `GET /api/status` | GET | Full system status JSON |
| `POST /api/donate` | POST | Submit donation (JSON body) |
| `GET /api/security` | GET | Security report + audit log |
