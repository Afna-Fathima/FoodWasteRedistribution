# Security Analysis & Implementation

## Threat Model

The Distributed Food Waste Redistribution Platform handles donor/recipient PII, location data, and financial donation metadata. The following threats were identified and mitigated.

---

## Threats, Mechanisms & Mitigations

| # | Threat | Attack Vector | Mitigation | Implementation |
|---|---|---|---|---|
| 1 | Unauthorized access | API calls without credentials | HMAC-SHA256 token auth | `security.py: login(), verify_token()` |
| 2 | Brute force login | Repeated password attempts | Account lockout (5 attempts / 5 min) | `security.py: _is_locked_out()` |
| 3 | API abuse / DDoS | Flooding API endpoints | Token bucket rate limiting (60 req/min/IP) | `security.py: _check_rate_limit()` |
| 4 | Privilege escalation | Donor acting as admin | Role-Based Access Control (RBAC) | `security.py: check_permission()` |
| 5 | Data tampering (in transit) | MITM modifying messages | HMAC message signing | `security.py: sign_message(), verify_message()` |
| 6 | Password theft | Database breach | PBKDF2-HMAC-SHA256 + salt (100K iterations) | `security.py: _hash_password()` |
| 7 | PII exposure | Database dump | Field-level encryption | `security.py: encrypt_field()` |
| 8 | Session hijacking | Token theft | Token expiry (1 hour) + revocation | `security.py: revoke_token()` |
| 9 | Weak passwords | Credential stuffing | Password strength enforcement | `security.py: _validate_password_strength()` |
| 10 | Audit evasion | Covering attack tracks | Comprehensive audit logging | `security.py: _audit()` |

---

## Authentication Flow

```
Client                    SecurityModule               Coordinator
  |                            |                            |
  |── login(user, pass) ──────>|                            |
  |                       [rate limit check]                |
  |                       [lockout check]                   |
  |                       [PBKDF2 verify]                   |
  |<── {token, role} ─────────|                            |
  |                                                         |
  |── submit_donation(..., token) ─────────────────────────>|
  |                                               [verify_token]
  |                                               [RBAC check]
  |<── {success, donation_id} ──────────────────────────────|
```

---

## Role-Based Access Control

| Role | Permissions |
|---|---|
| `DONOR` | `submit_donation`, `view_own_donations` |
| `RECIPIENT` | `request_pickup`, `view_available_donations` |
| `COORDINATOR` | `manage_workers`, `view_all_donations`, `match_donations` |
| `ADMIN` | All permissions + `manage_users`, `view_audit_log`, `system_config` |

---

## Token Format

Tokens use a custom HMAC-SHA256 signed format:

```
BASE64URL(payload) . HMAC-SHA256(BASE64URL(payload), SECRET_KEY)
```

**Payload fields:**
- `sub`: user_id
- `role`: user role
- `iat`: issued-at timestamp
- `exp`: expiry timestamp (iat + 3600s)

---

## Cryptographic Choices

| Algorithm | Use Case | Justification |
|---|---|---|
| PBKDF2-HMAC-SHA256 | Password hashing | 100K iterations makes brute-force expensive |
| HMAC-SHA256 | Token signing, message integrity | Fast, secure, no private key infrastructure needed |
| XOR cipher (demo) | Field encryption | Educational demo; production uses AES-256-GCM |
| `hmac.compare_digest` | Signature comparison | Constant-time comparison prevents timing attacks |

---

## Production Recommendations

1. **Replace XOR cipher** with `cryptography` library AES-256-GCM for field encryption
2. **Use TLS 1.3** for all socket communication between nodes
3. **Store SECRET_KEY** in environment variable / secrets manager (never in code)
4. **Rotate tokens** every 15 minutes for high-security deployments
5. **Add OAuth2** for third-party NGO integrations
6. **Enable mutual TLS (mTLS)** for coordinator ↔ worker communication
