# Contributing to Kairo

First off, **thank you for considering contributing to Kairo!** 🎉

Open-source projects thrive because of people like you—whether you are writing your very first pull request, improving documentation so non-technical readers can follow along, reporting a tricky edge case, or optimizing Raft consensus replication.

By participating in this project, you agree to abide by our **[Code of Conduct](./CODE_OF_CONDUCT.md)**.

---

## 📋 Table of Contents

- [Ways Anyone Can Contribute](#-ways-anyone-can-contribute)
- [Getting Started: Local Development Setup](#-getting-started-local-development-setup)
- [Step-by-Step Contribution Workflow](#-step-by-step-contribution-workflow)
- [Branching Strategy & Automated Releases](#-branching-strategy--automated-releases)
- [Navigating the Codebase & Design Invariants](#-navigating-the-codebase--design-invariants)
- [Coding Standards & Conventions](#-coding-standards--conventions)
- [Testing & Verification Checklist](#-testing--verification-checklist)
- [Updating API Documentation](#-updating-api-documentation)
- [Pull Request Review Process](#-pull-request-review-process)
- [Licensing](#-licensing)

---

## 🌟 Ways Anyone Can Contribute

You **do not** have to be a distributed systems expert—or even write code—to make a meaningful impact on Kairo:

### Non-Code Contributions (Welcome & Valued!)
- **Documentation & Clarity:** Fix typos, clarify jargon, add plain-English analogies, or improve setup instructions for Windows/macOS/Linux users.
- **Examples & Tutorials:** Share sample apps, integration guides, or real-world recipes (feature flags, leader election, distributed locks, etc.).
- **Bug Reports:** Found something confusing or broken? Open an issue using our [Bug Report template](./.github/ISSUE_TEMPLATE/bug_report.yml).
- **Feature Ideas & Use Cases:** Tell us how you want to use Kairo via our [Feature Request template](./.github/ISSUE_TEMPLATE/feature_request.yml).
- **Testing & Feedback:** Try spinning up a cluster with Docker and let us know where the onboarding experience felt rough.

### Code Contributions
- **Core Consensus & Storage (`internal/raft`, `internal/storage`, `internal/state`):** Raft protocol improvements, snapshot/WAL optimizations, eviction policies, watcher improvements.
- **HTTP API & Smart Proxy (`internal/api`, `pkg/proxy`):** Endpoints, routing optimizations, discovery, observability headers.
- **Client SDKs (`pkg/client`, `sdk/typescript`):** Keeping Go and TypeScript SDKs ergonomic, zero-dependency, and in parity with the server API.
- **Verification & Chaos (`tests/`, `cmd/chaos-harness`):** Linearizability test scenarios, fault-injection cases, Testcontainers E2E suites.

> **Tip for first-time contributors:** Look for issues tagged `good first issue` or `help wanted`. Feel free to comment on an issue to ask questions or let others know you'd like to work on it!

---

## 🛠 Getting Started: Local Development Setup

### Prerequisites

| Tool | Required For | Minimum Version |
| :--- | :--- | :--- |
| **Git** | All contributions | Any modern version |
| **Go** | Core server, proxy, Go SDK, Go tests | **1.26+** |
| **Docker & Docker Compose** | Cluster runs, Testcontainers E2E tests | Docker Engine 24+ / Docker Desktop |
| **Node.js & pnpm** | TypeScript SDK (`sdk/typescript`) & OpenAPI doc generation | **Node 18+**, `pnpm` |
| **Make** | Convenience commands (`make start`, `make test-local`, etc.) | GNU Make (optional) |

### 1. Fork & Clone

1. Click **Fork** at the top right of [github.com/ABUDIYAAAA/kairo](https://github.com/ABUDIYAAAA/kairo).
2. Clone your fork locally and add the upstream remote:

```bash
git clone https://github.com/<your-username>/kairo.git
cd kairo
git remote add upstream https://github.com/ABUDIYAAAA/kairo.git
```

### 2. Verify Your Environment

```bash
# Run Go unit & integration tests locally
make test-local

# (Optional) Verify the TypeScript SDK builds and passes tests
cd sdk/typescript
pnpm install
pnpm typecheck
pnpm test
pnpm build
cd ../..

# (Optional) Boot a 3-node Docker cluster + Smart Proxy
make start
make status
make stop
```

---

## 🔀 Step-by-Step Contribution Workflow

1. **Sync with `develop` (or `main` for hotfixes) before starting:**
   ```bash
   git checkout develop
   git pull upstream develop
   ```

2. **Create a descriptive branch:**
   ```bash
   git checkout -b feat/your-feature-name
   # or fix/short-bug-description, docs/improve-quickstart, test/add-partition-case
   ```

3. **Make focused, well-tested changes:**
   - Keep pull requests focused on one logical change so reviews stay fast and clear.
   - If you're planning a large architectural change, open an issue first to align on design before writing lots of code.

4. **Run the relevant tests & linters** (see [Testing & Verification Checklist](#-testing--verification-checklist)).

5. **Commit using Conventional Commits:**
   ```bash
   git commit -m "feat(raft): add batching support for append entries"
   ```
   > Commit prefixes drive automated release versioning when merged to `main`: `fix:` / `perf:` / `chore:` → **patch**, `feat:` → **minor**, `BREAKING CHANGE` or `!:` → **major**.

6. **Push and open a Pull Request:**
   ```bash
   git push origin feat/your-feature-name
   ```
   Open a PR against `ABUDIYAAAA/kairo:develop` (or `main` for urgent fixes) and fill out the [Pull Request template](./.github/PULL_REQUEST_TEMPLATE.md).

---

## 🌳 Branching Strategy & Automated Releases

| Branch | Purpose | CI / Release Behavior |
| :--- | :--- | :--- |
| **`main`** | Production & releases (protected) | Merging runs all tests, then selectively releases changed SDKs (semver tags + `pkg.go.dev` + npm) and rebuilds/pushes the Docker image. |
| **`develop`** | Integration branch for upcoming changes | Runs CI checks (`gofmt`, `go vet`, Go `-race` tests, TS SDK build/tests, Docker build check) on every push and PR. |
| **`feat/*`, `fix/*`, `docs/*`, `test/*`, `chore/*`** | Short-lived feature/fix branches | Branch off `develop`, open a PR back to `develop` (or `main` for urgent hotfixes). |

### What Happens Automatically on Merge to `main`

The [`Test & Release`](./.github/workflows/release.yml) workflow runs:

1. **Tests:** `go vet ./...`, `go test -race -count=1 ./internal/... ./pkg/... ./cmd/...`, and TypeScript SDK `typecheck`, `build`, and unit tests.
2. **Go SDK Release** (when `pkg/client/`, `internal/wire/`, or `internal/state/` changed):
   - Computes the next semver tag (`vX.Y.Z`) from Conventional Commits.
   - Creates & pushes the tag and a GitHub Release with auto-generated notes.
   - Triggers `pkg.go.dev` indexing via `GOPROXY=proxy.golang.org go list -m`.
3. **TypeScript SDK Release** (when `sdk/typescript/` changed):
   - Bumps `sdk/typescript/package.json` version and pushes a `ts-vX.Y.Z` tag (`[skip ci]`).
   - Publishes `@abudiyaaaa/kairo-js` to npm when the `NPM_TOKEN` repository secret is configured.
4. **Docker Image Rebuild & Push** (when `cmd/`, `internal/`, `pkg/`, `api/`, `go.mod`, `go.sum`, or `Dockerfile` changed):
   - Publishes `ghcr.io/abudiyaaaa/kairo:latest`, `:sha-<short>`, and `:vX.Y.Z` automatically via `GITHUB_TOKEN`.
   - Also publishes to Docker Hub (`<user>/kairo`) when `DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN` secrets are configured.

### Optional Repository Secrets (Settings → Secrets and variables → Actions)

| Secret | Required For |
| :--- | :--- |
| `NPM_TOKEN` | Publishing `@abudiyaaaa/kairo-js` to npmjs.org |
| `DOCKERHUB_USERNAME` | Pushing Docker images to Docker Hub (in addition to GHCR) |
| `DOCKERHUB_TOKEN` | Docker Hub access token |

---

## 🧭 Navigating the Codebase & Design Invariants

Understanding Kairo's core architectural rules will help your PR sail through review:

| Directory | Responsibility | Key Design Invariant |
| :--- | :--- | :--- |
| `internal/raft/raft.go` | Pure Raft finite state machine | **Strictly deterministic:** NO goroutines, NO mutexes, NO network I/O, NO disk I/O, and NO `time.Now()` inside `Raft`. All side effects go through `Ready` batches handled by `node.go` / `server.go`. |
| `internal/storage/` | Crash-recoverable WAL, HardState, Snapshots | **Strict durability:** `FileStorage` must `fsync` log entries, state updates, and snapshots before acknowledging writes. Log entries carry CRC32 checksums and handle torn tail writes cleanly on recovery. |
| `internal/state/` | Versioned KV store, CAS, memory limits, watchers | Thread-safe, deterministic application of committed commands. Deduplicates retried writes via Raft §8 client sessions (`ClientID` + `SequenceNum`). |
| `internal/auth/` | HTTP Basic Auth & `auth.json` persistence | **Constant-time credential comparison** (`crypto/subtle`). Never log plaintext passwords. `auth.json` must be written with `0600` permissions. |
| `internal/api/` | HTTP & SSE handlers | Standard JSON responses/errors via `writeJSON` / `writeError`. Every HTTP endpoint change must also update `api/openapi.yaml`. |
| `internal/wire/` | Multiplexed binary `KRP1` TCP protocol | Single-port `MuxListener` serving both `KRP1` binary and HTTP/1.1. Preserve zero-alloc read/write fast paths. |
| `pkg/client/` | Go Client SDK | Uses `KRP1` binary TCP by default (automatic HTTP fallback). Zero third-party dependencies. |
| `pkg/proxy/` | Smart Cluster Proxy | Zero-decode `KRP1` binary proxy + HTTP/SSE router. Routes writes to leader, spreads reads/watches across followers. |
| `sdk/typescript/` | TypeScript SDK (`@abudiyaaaa/kairo-js`) | **Zero runtime dependencies**—uses `KRP1` binary TCP in Node.js by default with automatic `fetch`/SSE fallback for browsers and Edge runtimes. |
| `tests/` | Simulation, linearizability, Testcontainers & chaos | Deterministic simulations must remain reproducible and free of flaky wall-clock assumptions where possible. |

---

## 📏 Coding Standards & Conventions

### Commit Messages (Conventional Commits)

We follow [Conventional Commits](https://www.conventionalcommits.org/) (matching our existing Git history):

```text
<type>(<optional scope>): <short imperative summary>
```

Common types:
- `feat`: A new feature (e.g., `feat(proxy): add weighted follower read routing`)
- `fix`: A bug fix (e.g., `fix(raft): handle single-node commit index advancement`)
- `docs`: Documentation-only changes (e.g., `docs: clarify Docker credential reset behavior`)
- `test`: Adding or updating tests (e.g., `test: add partition healing linearizability case`)
- `refactor`: Code restructuring without behavior changes
- `perf`: Performance improvements
- `chore`: Build, Makefile, dependency, or CI maintenance

### Go Style Guidelines
- Format all Go files with `gofmt -s -w .` before committing.
- Run `go vet ./...` and fix all warnings.
- Write idiomatic Go: handle errors explicitly, wrap errors with `%w`, propagate `context.Context`, and avoid leaking goroutines.
- Keep `pkg/client` strictly free of third-party dependencies.

### TypeScript SDK Guidelines (`sdk/typescript`)
- Keep runtime dependencies at **zero** (`dependencies` must stay empty).
- Pass `pnpm typecheck`, `pnpm test`, and `pnpm build`.
- Preserve dual ESM + CJS outputs and TypeScript declaration files (`dist/`).

---

## ✅ Testing & Verification Checklist

Before opening a pull request, run the checks that match the area you touched:

| Area Changed | Required Commands |
| :--- | :--- |
| **Any Go code** | `gofmt -l .` (must be empty), `go vet ./...`, `go test -race -count=1 ./internal/... ./pkg/... ./cmd/...` |
| **Raft / Consensus / Storage** | `make test-sim` and `go test -v -race -run TestLinearizability ./tests` |
| **Proxy / Docker / E2E** | `make test-containers` (requires Docker running) |
| **High-Concurrency / Resilience** | `make test-chaos` or `make chaos-harness DURATION=5s` |
| **TypeScript SDK** | `cd sdk/typescript && pnpm typecheck && pnpm test && pnpm build` |
| **HTTP API / OpenAPI** | `make docs` (lints `api/openapi.yaml` and regenerates `docs/index.html` & `docs/API.md`) |

> **Writing new tests:** Bug fixes should include a regression test that fails before your fix and passes after. New features should include unit tests (and simulation or integration tests when touching distributed behavior).

---

## 📖 Updating API Documentation

If you add or modify any HTTP route, query parameter, request body, status code, or response header in `internal/api/` or `pkg/proxy/`:

1. Update [`api/openapi.yaml`](./api/openapi.yaml).
2. Run:
   ```bash
   make docs
   ```
   This validates the spec with Redocly (`make docs-lint`), builds [`docs/index.html`](./docs/index.html), and updates [`docs/API.md`](./docs/API.md).
3. Include the regenerated files in your commit.

---

## 👀 Pull Request Review Process

1. **Automated & Maintainer Review:** Maintainers review PRs for correctness, distributed-systems safety, test coverage, and clarity.
2. **Constructive Feedback:** Review comments are about improving the code, never personal. Ask questions freely if feedback is unclear.
3. **Keep PRs Up to Date:** If `main` moves ahead while your PR is open, rebase or merge `upstream/main` cleanly.
4. **Merge:** Once approved and all checks pass, a maintainer will merge your PR.

---

## 📄 Licensing

By submitting a contribution to Kairo, you agree that your contribution will be licensed under the **[Apache License, Version 2.0](./LICENSE)**, matching the rest of this repository.

---

Thank you again for helping make Kairo better for everyone! ⚡
