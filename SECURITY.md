# Security Policy

Security and data integrity are foundational to **Kairo**. We appreciate the community's help in keeping Kairo and its users safe through responsible vulnerability disclosure.

---

## 📦 Supported Versions

Security patches are applied to the latest active development branch and release series:

| Component / Version | Supported |
| :--- | :---: |
| `main` branch (Core Server, Proxy, Go SDK) | ✅ Yes |
| `@abudiyaaaa/kairo-js` `0.1.x` (TypeScript SDK) | ✅ Yes |
| Older / unmaintained forks or snapshots | ❌ No |

---

## 🚨 Reporting a Vulnerability

**Please do NOT report security vulnerabilities through public GitHub Issues, Pull Requests, or Discussions.**

Instead, report vulnerabilities privately using **GitHub Private Vulnerability Reporting**:

👉 **[Report a vulnerability via GitHub Security Advisories](https://github.com/ABUDIYAAAA/kairo/security/advisories/new)**

### What to Include in Your Report

To help us investigate and resolve the issue quickly, please include:

- **Affected component(s):** e.g., `cmd/kairo`, `internal/auth`, `internal/api`, `pkg/proxy`, `pkg/client`, `@abudiyaaaa/kairo-js`, or Docker packaging.
- **Vulnerability type & impact:** e.g., authentication bypass, privilege escalation, denial of service (DoS), memory exhaustion, consensus/data corruption, SSRF, etc.
- **Step-by-step reproduction instructions** or a minimal proof-of-concept (PoC) script / `curl` command.
- **Environment details:** OS, Go/Node version, Docker vs. bare-metal, cluster configuration.
- **Suggested mitigation or patch** (optional, but always appreciated).

### What You Can Expect (Response Timeline)

- **Acknowledgment:** Within **72 hours** of receiving your report.
- **Triage & Assessment:** Within **7 days**, we will confirm whether the vulnerability is reproducible, assess severity, and communicate next steps.
- **Fix & Coordinated Disclosure:** We aim to release a fix as quickly as possible based on severity (critical issues prioritized immediately) and coordinate public disclosure timing with you.
- **Credit:** With your permission, we will credit you in the security advisory and release notes.

---

## 🛡️ Security Architecture & Production Hardening Guide

Understanding Kairo's security boundaries helps you deploy it safely in staging or production environments:

### 1. Always Change Default Credentials
- Kairo ships with default local development credentials (`kairo` / `kairo-secret`). **Never run with default credentials outside local development.**
- Set strong, unique `KAIRO_AUTH_USER` and `KAIRO_AUTH_PASSWORD` values before first boot.
- On first startup, Kairo persists credentials to `<data-dir>/auth.json` with restrictive `0600` file permissions and verifies them using constant-time comparison (`crypto/subtle.ConstantTimeCompare`) to resist timing attacks.
- To rotate credentials later, update `auth.json` across all cluster nodes and `kairo-proxy` (or recreate the volumes in ephemeral environments).

### 2. Enable TLS for Client Traffic
- Kairo's HTTP Basic Auth transmits credentials in HTTP headers. **Always terminate TLS (HTTPS)** in front of Kairo nodes and `kairo-proxy` (e.g., via Nginx, Caddy, Envoy, AWS ALB, or a Kubernetes Ingress) whenever traffic crosses untrusted networks.
- Both the Go SDK (`pkg/client`) and TypeScript SDK (`@abudiyaaaa/kairo-js`) natively support encrypted endpoints via `https://` and `kairos://` URI schemes.

### 3. Isolate Internal Raft RPC Traffic (Port `8000`)
- Inter-node Raft RPC traffic (`internal/transport`, default port `8000`) uses internal TCP RPC and is **not** intended to be exposed to the public internet.
- Always restrict port `8000` to a private VPC subnet, internal Docker network (`kairo-net`), firewall allowlist, or encrypted service mesh / VPN (e.g., WireGuard, Tailscale, mTLS sidecar).

### 4. Configure Memory Limits to Mitigate Resource Exhaustion
- Set `-max-memory` / `KAIRO_MAX_MEMORY` (e.g., `512MB`, `2GB`) to cap the in-memory KV footprint and protect nodes against unbounded write growth or OOM kills.
- Choose `-eviction-policy=reject` (returns HTTP `507 Insufficient Storage`, safest for strict metadata) or `-eviction-policy=lru` (for bounded cache-like workloads).

### 5. Know Which Endpoints Bypass Authentication
By design, only the following read-only probe and documentation endpoints bypass HTTP Basic Auth:
- `/healthz`, `/livez`, `/proxy/healthz` (for Docker/Kubernetes liveness probes)
- `/docs`, `/openapi.yaml` (API schema documentation)

If you do not want `/docs` or `/openapi.yaml` reachable externally, block those paths at your reverse proxy or ingress controller.

### 6. Least-Privilege Container Runtime
- The official [`Dockerfile`](./Dockerfile) uses a multi-stage minimal `alpine:3.21` image and runs all binaries (`kairo`, `kairo-proxy`, `chaos-harness`) as a dedicated non-root user (`kairo`, UID/GID `10001`).
- Keep your Docker base images, Go toolchain, and dependencies up to date.

---

## 📋 Known Scope Boundaries

- **Plaintext local dev defaults:** Using `kairo:kairo-secret` over `http://127.0.0.1` in local Docker Compose is intentional for frictionless onboarding and is documented above as unsuitable for production.
- **Internal Raft transport encryption:** Native TLS on port `8000` is currently delegated to network-layer isolation (VPC/VPN/mesh) rather than built into `internal/transport`.

Thank you for helping keep Kairo secure!
