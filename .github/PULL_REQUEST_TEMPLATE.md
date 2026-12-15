## Summary

<!-- Briefly explain what this PR changes and why. Link related issues (e.g., Fixes #123). -->

## Type of Change

- [ ] 🐛 Bug fix (non-breaking change that fixes an issue)
- [ ] ✨ New feature (non-breaking change that adds functionality)
- [ ] 💥 Breaking change (fix or feature that would cause existing behavior to change)
- [ ] 📚 Documentation / examples update
- [ ] 🧪 Tests / simulation / chaos verification
- [ ] 🔧 Refactoring / build / tooling

## Area(s) Affected

- [ ] Core Raft / Storage / State (`internal/raft`, `internal/storage`, `internal/state`)
- [ ] HTTP API / Auth (`internal/api`, `internal/auth`, `api/openapi.yaml`)
- [ ] Smart Proxy (`pkg/proxy`, `cmd/kairo-proxy`)
- [ ] Go Client SDK (`pkg/client`)
- [ ] TypeScript SDK (`sdk/typescript`)
- [ ] Docker / Makefile / Chaos Harness

## How Has This Been Tested?

<!-- Describe the tests you ran and include command output if relevant. -->

- [ ] `go vet ./...` and `go test -race -count=1 ./internal/... ./pkg/... ./cmd/...`
- [ ] `make test-sim` / `go test -v -race -run TestLinearizability ./tests` (if touching Raft/state/storage)
- [ ] `make test-containers` (if touching Docker/proxy/cluster E2E)
- [ ] `cd sdk/typescript && pnpm typecheck && pnpm test && pnpm build` (if touching TypeScript SDK)
- [ ] `make docs` (if touching HTTP endpoints or `api/openapi.yaml`)

## Checklist

- [ ] My code follows the project's style guidelines (`gofmt -s`, Conventional Commits)
- [ ] I have added or updated tests covering my changes
- [ ] I have updated documentation (`README.md`, SDK READMEs, `api/openapi.yaml`) where needed
- [ ] I did not introduce third-party dependencies into `pkg/client` or runtime dependencies into `sdk/typescript`
- [ ] I have reviewed my own diff carefully before requesting review
