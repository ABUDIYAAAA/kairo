package auth

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/metrics"
	"golang.org/x/crypto/argon2"
)

const (
	// DefaultUsername is the default root username when none is configured.
	DefaultUsername = "kairo"

	// DefaultPassword is kept only for static test managers / explicit dev configs.
	DefaultPassword = "kairo-secret"

	// AuthFileName is the persistent file name inside the node/proxy data directory.
	AuthFileName = "auth.json"

	// Argon2id parameters (OWASP-aligned, balanced for fast first-verify + strong offline resistance).
	argonTime    uint32 = 1
	argonMemory  uint32 = 64 * 1024 // 64 MiB
	argonThreads uint8  = 4
	argonKeyLen  uint32 = 32
	argonSaltLen        = 16

	// Auth failure rate limit: max 20 failures per 10 seconds per source IP.
	defaultFailLimit  = 20
	defaultFailWindow = 10 * time.Second
)

var (
	ErrPasswordRequired = errors.New("auth: KAIRO_AUTH_PASSWORD is required on first boot (no existing auth.json found)")
	ErrUserNotFound     = errors.New("auth: user not found")
	ErrInvalidRole      = errors.New("auth: invalid role (expected admin, readwrite, or readonly)")
	ErrCannotDeleteRoot = errors.New("auth: cannot delete the primary admin user")
)

// Role controls coarse-grained authorization level.
type Role string

const (
	RoleAdmin     Role = "admin"
	RoleReadWrite Role = "readwrite"
	RoleReadOnly  Role = "readonly"
)

func ValidRole(r Role) bool {
	return r == RoleAdmin || r == RoleReadWrite || r == RoleReadOnly
}

// UserRecord is persisted to auth.json (never stores plaintext passwords).
type UserRecord struct {
	Username     string    `json:"username"`
	PasswordHash string    `json:"password_hash"`
	Role         Role      `json:"role"`
	Prefixes     []string  `json:"prefixes,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
}

// UserView is a safe public view of a user (excludes password hashes).
type UserView struct {
	Username  string    `json:"username"`
	Role      Role      `json:"role"`
	Prefixes  []string  `json:"prefixes,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// User represents an authenticated principal attached to a request or wire connection.
type User struct {
	Username string
	Role     Role
	Prefixes []string
}

// CanAdmin returns true if the user has administrative privileges.
func (u *User) CanAdmin() bool {
	return u != nil && u.Role == RoleAdmin
}

// CanWriteAny returns true if the user has write-capable role privileges (admin or readwrite).
func (u *User) CanWriteAny() bool {
	return u != nil && (u.Role == RoleAdmin || u.Role == RoleReadWrite)
}

// CanRead returns true if the user may read/watch/scan the given key or prefix.
func (u *User) CanRead(key string) bool {
	if u == nil {
		return false
	}
	if u.Role == RoleAdmin {
		return true
	}
	return u.matchesPrefix(key)
}

// CanWrite returns true if the user may mutate (PUT/DELETE) the given key.
func (u *User) CanWrite(key string) bool {
	if u == nil {
		return false
	}
	if u.Role == RoleAdmin {
		return true
	}
	if u.Role != RoleReadWrite {
		return false
	}
	return u.matchesPrefix(key)
}

func (u *User) matchesPrefix(key string) bool {
	if len(u.Prefixes) == 0 {
		return true
	}
	for _, p := range u.Prefixes {
		if p == "*" || p == "" || strings.HasPrefix(key, p) {
			return true
		}
	}
	return false
}

type authFileV2 struct {
	Version     int          `json:"version"`
	PrimaryUser string       `json:"primary_user"`
	Users       []UserRecord `json:"users"`
}

// legacyV1Credentials is used solely to auto-migrate older plaintext auth.json files on load.
type legacyV1Credentials struct {
	Username  string    `json:"username"`
	Password  string    `json:"password"`
	CreatedAt time.Time `json:"created_at"`
}

type userContextKey struct{}

// UserFromContext retrieves the authenticated *User from an HTTP request context.
func UserFromContext(ctx context.Context) *User {
	if ctx == nil {
		return nil
	}
	if u, ok := ctx.Value(userContextKey{}).(*User); ok {
		return u
	}
	return nil
}

// ContextWithUser returns a child context carrying the authenticated *User.
func ContextWithUser(ctx context.Context, u *User) context.Context {
	return context.WithValue(ctx, userContextKey{}, u)
}

// ErrAuthSaturated is returned immediately when the global Argon2id concurrency
// semaphore is full, protecting the node against CPU/memory exhaustion floods.
var ErrAuthSaturated = errors.New("auth: password hashing capacity saturated")

// maxConcurrentArgon2 caps simultaneous Argon2id derivations globally (8 × 64 MiB max).
const maxConcurrentArgon2 = 8

var argonSem = make(chan struct{}, maxConcurrentArgon2)

func tryAcquireArgonSlot() bool {
	select {
	case argonSem <- struct{}{}:
		metrics.AuthArgon2Inflight.Add(1)
		return true
	default:
		metrics.AuthSaturatedTotal.Add(1)
		return false
	}
}

func releaseArgonSlot() {
	<-argonSem
	metrics.AuthArgon2Inflight.Add(-1)
}

// HashPassword hashes a plaintext password with Argon2id and a random 16-byte salt.
// Returns ErrAuthSaturated immediately if the global Argon2id concurrency limit is reached.
func HashPassword(password string) (string, error) {
	if !tryAcquireArgonSlot() {
		return "", ErrAuthSaturated
	}
	defer releaseArgonSlot()

	salt := make([]byte, argonSaltLen)
	if _, err := rand.Read(salt); err != nil {
		return "", fmt.Errorf("auth: failed to generate salt: %w", err)
	}
	sum := argon2.IDKey([]byte(password), salt, argonTime, argonMemory, argonThreads, argonKeyLen)
	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s",
		argon2.Version, argonMemory, argonTime, argonThreads,
		base64.RawStdEncoding.EncodeToString(salt),
		base64.RawStdEncoding.EncodeToString(sum),
	), nil
}

// VerifyPasswordHash checks a plaintext password against a stored Argon2id PHC string.
func VerifyPasswordHash(password, encoded string) bool {
	ok, err := VerifyPasswordHashStrict(password, encoded)
	return err == nil && ok
}

// VerifyPasswordHashStrict checks a plaintext password against a stored Argon2id PHC string,
// returning ErrAuthSaturated immediately if the global Argon2id concurrency semaphore is full.
func VerifyPasswordHashStrict(password, encoded string) (bool, error) {
	parts := strings.Split(encoded, "$")
	if len(parts) != 6 || parts[1] != "argon2id" {
		return false, nil
	}
	var mem, iter uint32
	var par uint8
	if _, err := fmt.Sscanf(parts[3], "m=%d,t=%d,p=%d", &mem, &iter, &par); err != nil {
		return false, nil
	}
	salt, err := base64.RawStdEncoding.DecodeString(parts[4])
	if err != nil {
		return false, nil
	}
	expected, err := base64.RawStdEncoding.DecodeString(parts[5])
	if err != nil {
		return false, nil
	}
	if !tryAcquireArgonSlot() {
		return false, ErrAuthSaturated
	}
	defer releaseArgonSlot()

	actual := argon2.IDKey([]byte(password), salt, iter, mem, par, uint32(len(expected)))
	return subtle.ConstantTimeCompare(actual, expected) == 1, nil
}

type ipFailBucket struct {
	count   int
	resetAt time.Time
}

type failLimiter struct {
	mu      sync.Mutex
	buckets map[string]*ipFailBucket
	limit   int
	window  time.Duration
}

func newFailLimiter(limit int, window time.Duration) *failLimiter {
	return &failLimiter{
		buckets: make(map[string]*ipFailBucket),
		limit:   limit,
		window:  window,
	}
}

func (l *failLimiter) isBlocked(ip string) bool {
	l.mu.Lock()
	b, ok := l.buckets[ip]
	if !ok {
		l.mu.Unlock()
		return false
	}
	now := time.Now()
	if now.After(b.resetAt) {
		delete(l.buckets, ip)
		l.mu.Unlock()
		return false
	}
	blocked := b.count >= l.limit
	l.mu.Unlock()
	return blocked
}

func (l *failLimiter) recordFailure(ip string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := time.Now()
	// Bound memory if bombarded from many distinct IPs
	if len(l.buckets) > 10000 {
		for k, v := range l.buckets {
			if now.After(v.resetAt) {
				delete(l.buckets, k)
			}
		}
	}
	b, ok := l.buckets[ip]
	if !ok || now.After(b.resetAt) {
		l.buckets[ip] = &ipFailBucket{count: 1, resetAt: now.Add(l.window)}
		return false
	}
	b.count++
	return b.count >= l.limit
}

// Manager enforces authentication, RBAC/prefix ACLs, Argon2id storage, hot rotation,
// and auth-failure rate limiting while keeping verified steady-state auth sub-microsecond.
type Manager struct {
	mu          sync.RWMutex
	path        string
	primaryUser string
	primaryPass string // only populated in-memory when explicitly supplied at startup/static init for upstream proxy dialing
	users       map[string]*UserRecord

	// Process-local random pepper + verified credential cache for sub-microsecond hot path.
	pepper    [32]byte
	credCache sync.Map // hex(HMAC-SHA256(pepper, user+"\x00"+pass)) -> *User
	hdrCache  sync.Map // hex(HMAC-SHA256(pepper, rawAuthHeader)) -> *User

	trustedIPs   map[string]struct{}
	trustedCIDRs []*net.IPNet

	changeMu    sync.RWMutex
	changeHooks []func()

	limiter *failLimiter
}

func newManagerBase(path string) *Manager {
	m := &Manager{
		path:    path,
		users:   make(map[string]*UserRecord),
		limiter: newFailLimiter(defaultFailLimit, defaultFailWindow),
	}
	_, _ = rand.Read(m.pepper[:])
	return m
}

func (m *Manager) cacheKey(parts ...string) string {
	mac := hmac.New(sha256.New, m.pepper[:])
	for i, p := range parts {
		if i > 0 {
			mac.Write([]byte{0})
		}
		mac.Write([]byte(p))
	}
	return hex.EncodeToString(mac.Sum(nil))
}

// OnAuthChange registers a callback invoked asynchronously whenever users, passwords,
// roles, or prefix ACLs are modified, rotated, reloaded, or replicated via Raft.
func (m *Manager) OnAuthChange(fn func()) {
	if fn == nil {
		return
	}
	m.changeMu.Lock()
	m.changeHooks = append(m.changeHooks, fn)
	m.changeMu.Unlock()
}

// UserFingerprint returns an opaque fingerprint of username's current password hash, role,
// and prefix ACLs, or ("", false) if the user no longer exists.
func (m *Manager) UserFingerprint(username string) (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	rec, ok := m.users[username]
	if !ok {
		return "", false
	}
	return rec.PasswordHash + "|" + string(rec.Role) + "|" + strings.Join(rec.Prefixes, "\x00"), true
}

func (m *Manager) clearCaches() {
	m.credCache.Range(func(k, _ any) bool {
		m.credCache.Delete(k)
		return true
	})
	m.hdrCache.Range(func(k, _ any) bool {
		m.hdrCache.Delete(k)
		return true
	})
	m.changeMu.RLock()
	hooks := append([]func(){}, m.changeHooks...)
	m.changeMu.RUnlock()
	for _, fn := range hooks {
		go fn()
	}
}

func (m *Manager) writeAuthFileLocked() error {
	if m.path == "" {
		return nil
	}
	users := make([]UserRecord, 0, len(m.users))
	for _, u := range m.users {
		users = append(users, *u)
	}
	payload := authFileV2{
		Version:     2,
		PrimaryUser: m.primaryUser,
		Users:       users,
	}
	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return fmt.Errorf("auth: failed to marshal auth.json: %w", err)
	}
	tmpPath := m.path + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return fmt.Errorf("auth: failed to create temp auth file: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, m.path); err != nil {
		return err
	}
	return os.Chmod(m.path, 0600)
}

func (m *Manager) loadFromDiskLocked() (bool, error) {
	data, err := os.ReadFile(m.path)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	var v2 authFileV2
	if err := json.Unmarshal(data, &v2); err == nil && v2.Version == 2 && len(v2.Users) > 0 {
		m.users = make(map[string]*UserRecord, len(v2.Users))
		for i := range v2.Users {
			rec := v2.Users[i]
			if !ValidRole(rec.Role) {
				rec.Role = RoleAdmin
			}
			m.users[rec.Username] = &rec
		}
		m.primaryUser = v2.PrimaryUser
		if m.primaryUser == "" {
			m.primaryUser = v2.Users[0].Username
		}
		m.clearCaches()
		return true, nil
	}

	// Auto-migrate legacy v1 plaintext auth.json to Argon2id v2 in-place
	var v1 legacyV1Credentials
	if err := json.Unmarshal(data, &v1); err == nil && v1.Username != "" && v1.Password != "" {
		hash, err := HashPassword(v1.Password)
		if err != nil {
			return false, err
		}
		created := v1.CreatedAt
		if created.IsZero() {
			created = time.Now().UTC()
		}
		m.users = map[string]*UserRecord{
			v1.Username: {
				Username:     v1.Username,
				PasswordHash: hash,
				Role:         RoleAdmin,
				CreatedAt:    created,
			},
		}
		m.primaryUser = v1.Username
		m.clearCaches()
		if err := m.writeAuthFileLocked(); err != nil {
			return false, err
		}
		slog.Info("migrated legacy plaintext auth.json to Argon2id v2 format", slog.String("path", m.path))
		return true, nil
	}

	return false, fmt.Errorf("auth: invalid or corrupted auth.json at %q", m.path)
}

// InitOrLoadCredentials checks dataDir for an existing auth.json file.
// If found, it loads persisted Argon2id credentials (auto-migrating legacy plaintext files).
// If not found, envPass MUST be non-empty or ErrPasswordRequired is returned.
func InitOrLoadCredentials(dataDir, envUser, envPass string) (*Manager, error) {
	if dataDir == "" {
		dataDir = "."
	}
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create auth storage directory %q: %w", dataDir, err)
	}

	authPath := filepath.Join(dataDir, AuthFileName)
	m := newManagerBase(authPath)

	loaded, err := m.loadFromDiskLocked()
	if err != nil {
		return nil, err
	}
	if loaded {
		// Retain envPass in memory only if it matches the persisted primary user (for proxy upstream dialing)
		if envPass != "" {
			if u, ok := m.VerifyUser(m.primaryUser, envPass); ok && u != nil {
				m.primaryPass = envPass
			}
		}
		return m, nil
	}

	user := strings.TrimSpace(envUser)
	pass := strings.TrimSpace(envPass)
	if pass == "" {
		return nil, ErrPasswordRequired
	}
	if user == "" {
		user = DefaultUsername
	}

	hash, err := HashPassword(pass)
	if err != nil {
		return nil, err
	}
	m.primaryUser = user
	m.primaryPass = pass
	m.users[user] = &UserRecord{
		Username:     user,
		PasswordHash: hash,
		Role:         RoleAdmin,
		CreatedAt:    time.Now().UTC(),
	}
	if err := m.writeAuthFileLocked(); err != nil {
		return nil, err
	}
	// Pre-warm cache for the initial root credentials
	m.warmUserCache(user, pass, &User{Username: user, Role: RoleAdmin})
	return m, nil
}

// NewStaticManager creates an in-memory manager (used in unit tests / ephemeral harnesses).
func NewStaticManager(username, password string) *Manager {
	if username == "" {
		username = DefaultUsername
	}
	if password == "" {
		password = DefaultPassword
	}
	m := newManagerBase("")
	hash, _ := HashPassword(password)
	m.primaryUser = username
	m.primaryPass = password
	m.users[username] = &UserRecord{
		Username:     username,
		PasswordHash: hash,
		Role:         RoleAdmin,
		CreatedAt:    time.Now().UTC(),
	}
	m.warmUserCache(username, password, &User{Username: username, Role: RoleAdmin})
	return m
}

func (m *Manager) warmUserCache(user, pass string, principal *User) {
	m.credCache.Store(m.cacheKey(user, pass), principal)
	rawHdr := "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
	m.hdrCache.Store(m.cacheKey(rawHdr), principal)
}

// Username returns the primary admin username.
func (m *Manager) Username() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.primaryUser
}

// Password returns the in-memory primary password when available (e.g. proxy upstream auth / tests).
func (m *Manager) Password() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.primaryPass
}

// Path returns the path where auth.json is stored.
func (m *Manager) Path() string {
	return m.path
}

// Reload reloads auth.json from disk and invalidates cached verifications (e.g. on SIGHUP).
func (m *Manager) Reload() error {
	if m.path == "" {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	loaded, err := m.loadFromDiskLocked()
	if err != nil {
		return err
	}
	if !loaded {
		return fmt.Errorf("auth: auth.json not found at %q", m.path)
	}
	slog.Info("reloaded auth credentials from disk", slog.String("path", m.path))
	return nil
}

// ExportUsersJSON serializes the current user database (sorted by username) for Raft replication.
func (m *Manager) ExportUsersJSON() ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.marshalUsersLocked(m.users, m.primaryUser)
}

func (m *Manager) marshalUsersLocked(users map[string]*UserRecord, primaryUser string) ([]byte, error) {
	list := make([]UserRecord, 0, len(users))
	for _, u := range users {
		list = append(list, UserRecord{
			Username:     u.Username,
			PasswordHash: u.PasswordHash,
			Role:         u.Role,
			Prefixes:     append([]string(nil), u.Prefixes...),
			CreatedAt:    u.CreatedAt,
		})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Username < list[j].Username })
	return json.Marshal(authFileV2{
		Version:     2,
		PrimaryUser: primaryUser,
		Users:       list,
	})
}

// ApplyReplicatedUsersJSON atomically replaces the local user database from a Raft-replicated
// authFileV2 JSON payload, invalidating credential caches and persisting auth.json if configured.
func (m *Manager) ApplyReplicatedUsersJSON(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	var v2 authFileV2
	if err := json.Unmarshal(data, &v2); err != nil {
		return fmt.Errorf("auth: invalid replicated auth payload: %w", err)
	}
	if len(v2.Users) == 0 {
		return errors.New("auth: replicated auth payload contains no users")
	}
	nextUsers := make(map[string]*UserRecord, len(v2.Users))
	for i := range v2.Users {
		u := v2.Users[i]
		nextUsers[u.Username] = &UserRecord{
			Username:     u.Username,
			PasswordHash: u.PasswordHash,
			Role:         u.Role,
			Prefixes:     append([]string(nil), u.Prefixes...),
			CreatedAt:    u.CreatedAt,
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.users = nextUsers
	if v2.PrimaryUser != "" {
		m.primaryUser = v2.PrimaryUser
	}
	m.clearCaches()
	if m.path != "" {
		if err := m.writeAuthFileLocked(); err != nil {
			return err
		}
	}
	return nil
}

// PrepareUpsertUser validates and Argon2id-hashes a user upsert, returning the serialized
// authFileV2 JSON payload ready for Raft replication without mutating local state yet.
func (m *Manager) PrepareUpsertUser(username, password string, role Role, prefixes []string) ([]byte, error) {
	username = strings.TrimSpace(username)
	if username == "" {
		return nil, errors.New("auth: username cannot be empty")
	}
	if strings.TrimSpace(password) == "" {
		return nil, errors.New("auth: password cannot be empty")
	}
	if !ValidRole(role) {
		return nil, ErrInvalidRole
	}
	hash, err := HashPassword(password)
	if err != nil {
		return nil, err
	}
	copiedPrefixes := append([]string(nil), prefixes...)

	m.mu.RLock()
	defer m.mu.RUnlock()
	clone := make(map[string]*UserRecord, len(m.users)+1)
	for k, v := range m.users {
		clone[k] = v
	}
	clone[username] = &UserRecord{
		Username:     username,
		PasswordHash: hash,
		Role:         role,
		Prefixes:     copiedPrefixes,
		CreatedAt:    time.Now().UTC(),
	}
	return m.marshalUsersLocked(clone, m.primaryUser)
}

// PrepareDeleteUser validates a user deletion and returns the serialized authFileV2 JSON payload
// ready for Raft replication without mutating local state yet.
func (m *Manager) PrepareDeleteUser(username string) ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if username == m.primaryUser {
		return nil, ErrCannotDeleteRoot
	}
	if _, ok := m.users[username]; !ok {
		return nil, ErrUserNotFound
	}
	clone := make(map[string]*UserRecord, len(m.users))
	for k, v := range m.users {
		if k != username {
			clone[k] = v
		}
	}
	return m.marshalUsersLocked(clone, m.primaryUser)
}

// PrepareRotatePassword hashes newPassword with Argon2id and returns the serialized authFileV2
// JSON payload ready for Raft replication without mutating local state yet.
func (m *Manager) PrepareRotatePassword(username, newPassword string) ([]byte, error) {
	if strings.TrimSpace(newPassword) == "" {
		return nil, errors.New("auth: new password cannot be empty")
	}
	hash, err := HashPassword(newPassword)
	if err != nil {
		return nil, err
	}

	m.mu.RLock()
	defer m.mu.RUnlock()
	rec, ok := m.users[username]
	if !ok {
		return nil, ErrUserNotFound
	}
	clone := make(map[string]*UserRecord, len(m.users))
	for k, v := range m.users {
		clone[k] = v
	}
	clone[username] = &UserRecord{
		Username:     rec.Username,
		PasswordHash: hash,
		Role:         rec.Role,
		Prefixes:     append([]string(nil), rec.Prefixes...),
		CreatedAt:    rec.CreatedAt,
	}
	return m.marshalUsersLocked(clone, m.primaryUser)
}

// RotatePassword updates a user's password with a fresh Argon2id hash, persists auth.json,
// and immediately invalidates the old password from the in-memory cache.
func (m *Manager) RotatePassword(username, newPassword string) error {
	if strings.TrimSpace(newPassword) == "" {
		return errors.New("auth: new password cannot be empty")
	}
	hash, err := HashPassword(newPassword)
	if err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.users[username]
	if !ok {
		return ErrUserNotFound
	}
	rec.PasswordHash = hash
	if username == m.primaryUser {
		m.primaryPass = newPassword
	}
	m.clearCaches()
	if err := m.writeAuthFileLocked(); err != nil {
		return err
	}
	slog.Warn("audit: password rotated", slog.String("username", username))
	return nil
}

// UpsertUser creates or updates a user with an Argon2id password hash, role, and optional key-prefix ACLs.
func (m *Manager) UpsertUser(username, password string, role Role, prefixes []string) error {
	username = strings.TrimSpace(username)
	if username == "" {
		return errors.New("auth: username cannot be empty")
	}
	if strings.TrimSpace(password) == "" {
		return errors.New("auth: password cannot be empty")
	}
	if !ValidRole(role) {
		return ErrInvalidRole
	}
	hash, err := HashPassword(password)
	if err != nil {
		return err
	}

	copiedPrefixes := append([]string(nil), prefixes...)

	m.mu.Lock()
	defer m.mu.Unlock()
	m.users[username] = &UserRecord{
		Username:     username,
		PasswordHash: hash,
		Role:         role,
		Prefixes:     copiedPrefixes,
		CreatedAt:    time.Now().UTC(),
	}
	m.clearCaches()
	if err := m.writeAuthFileLocked(); err != nil {
		return err
	}
	slog.Warn("audit: user upserted", slog.String("username", username), slog.String("role", string(role)), slog.Any("prefixes", copiedPrefixes))
	return nil
}

// DeleteUser removes a non-primary user and invalidates the credential cache.
func (m *Manager) DeleteUser(username string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if username == m.primaryUser {
		return ErrCannotDeleteRoot
	}
	if _, ok := m.users[username]; !ok {
		return ErrUserNotFound
	}
	delete(m.users, username)
	m.clearCaches()
	if err := m.writeAuthFileLocked(); err != nil {
		return err
	}
	slog.Warn("audit: user deleted", slog.String("username", username))
	return nil
}

// ListUsers returns safe metadata for all configured users (never exposes hashes).
func (m *Manager) ListUsers() []UserView {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]UserView, 0, len(m.users))
	for _, u := range m.users {
		out = append(out, UserView{
			Username:  u.Username,
			Role:      u.Role,
			Prefixes:  append([]string(nil), u.Prefixes...),
			CreatedAt: u.CreatedAt,
		})
	}
	return out
}

// Verify checks username and password (returns bool for backwards compatibility).
func (m *Manager) Verify(user, pass string) bool {
	_, ok := m.VerifyUser(user, pass)
	return ok
}

// VerifyUser authenticates username/password using the lock-free HMAC cache first,
// falling back to Argon2id verification on cache miss.
func (m *Manager) VerifyUser(user, pass string) (*User, bool) {
	principal, err := m.VerifyUserStrict(user, pass)
	return principal, err == nil && principal != nil
}

// VerifyUserStrict authenticates username/password, distinguishing invalid credentials
// (returns nil, nil) from global Argon2id concurrency saturation (returns nil, ErrAuthSaturated).
func (m *Manager) VerifyUserStrict(user, pass string) (*User, error) {
	if user == "" || pass == "" {
		return nil, nil
	}
	ck := m.cacheKey(user, pass)
	if cached, ok := m.credCache.Load(ck); ok {
		return cached.(*User), nil
	}

	m.mu.RLock()
	rec, exists := m.users[user]
	var hash string
	var role Role
	var prefixes []string
	if exists {
		hash = rec.PasswordHash
		role = rec.Role
		prefixes = append([]string(nil), rec.Prefixes...)
	}
	m.mu.RUnlock()

	if !exists {
		return nil, nil
	}
	matched, err := VerifyPasswordHashStrict(pass, hash)
	if err != nil {
		return nil, err
	}
	if !matched {
		return nil, nil
	}

	principal := &User{
		Username: user,
		Role:     role,
		Prefixes: prefixes,
	}
	m.credCache.Store(ck, principal)
	return principal, nil
}

// IsRateLimited returns true if the given remote address has exceeded auth failure limits.
// SetTrustedProxies configures trusted reverse-proxy IPs and CIDRs (e.g. "127.0.0.1", "10.0.0.0/8").
// Requests arriving from a trusted proxy use the rightmost X-Forwarded-For hop for per-client-IP
// rate limiting so an attacker behind kairo-proxy cannot lock out the proxy's own IP.
func (m *Manager) SetTrustedProxies(entries []string) error {
	ips := make(map[string]struct{})
	var cidrs []*net.IPNet
	for _, raw := range entries {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		if strings.Contains(s, "/") {
			_, ipNet, err := net.ParseCIDR(s)
			if err != nil {
				return fmt.Errorf("auth: invalid trusted proxy CIDR %q: %w", s, err)
			}
			cidrs = append(cidrs, ipNet)
		} else {
			parsed := net.ParseIP(s)
			if parsed == nil {
				return fmt.Errorf("auth: invalid trusted proxy IP %q", s)
			}
			ips[parsed.String()] = struct{}{}
		}
	}
	m.mu.Lock()
	m.trustedIPs = ips
	m.trustedCIDRs = cidrs
	m.mu.Unlock()
	return nil
}

// IsTrustedProxy returns true if remoteAddr belongs to a configured trusted proxy IP or CIDR.
func (m *Manager) IsTrustedProxy(remoteAddr string) bool {
	peerIP := extractIP(remoteAddr)
	parsed := net.ParseIP(peerIP)

	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.trustedIPs) == 0 && len(m.trustedCIDRs) == 0 {
		return false
	}
	if parsed != nil {
		if _, ok := m.trustedIPs[parsed.String()]; ok {
			return true
		}
		for _, cidr := range m.trustedCIDRs {
			if cidr.Contains(parsed) {
				return true
			}
		}
	}
	return false
}

// ClientIP returns the effective client IP for rate limiting. If r.RemoteAddr is a trusted
// proxy, it extracts the rightmost X-Forwarded-For entry added by that proxy; otherwise it
// returns r.RemoteAddr's IP directly (preventing X-Forwarded-For spoofing by untrusted clients).
func (m *Manager) ClientIP(r *http.Request) string {
	peerIP := extractIP(r.RemoteAddr)
	if !m.IsTrustedProxy(peerIP) {
		return peerIP
	}
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		parts := strings.Split(xff, ",")
		for i := len(parts) - 1; i >= 0; i-- {
			if hop := strings.TrimSpace(parts[i]); hop != "" {
				return hop
			}
		}
	}
	return peerIP
}

func (m *Manager) IsRateLimited(remoteAddr string) bool {
	return m.limiter.isBlocked(extractIP(remoteAddr))
}

// RecordAuthFailure records a failed auth attempt for remoteAddr and logs an audit warning.
func (m *Manager) RecordAuthFailure(remoteAddr, protocol, user string) bool {
	ip := extractIP(remoteAddr)
	blocked := m.limiter.recordFailure(ip)
	metrics.AuthFailuresTotal.Add(1)
	if blocked {
		metrics.AuthRateLimitedTotal.Add(1)
	}
	slog.Warn("audit: authentication failed",
		slog.String("ip", ip),
		slog.String("protocol", protocol),
		slog.String("username", user),
		slog.Bool("rate_limited", blocked),
	)
	return blocked
}

func extractIP(remoteAddr string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return remoteAddr
	}
	return host
}

// Middleware returns an HTTP middleware that enforces authentication and rate limiting.
// Health probes and /docs + /openapi.yaml bypass authentication.
func (m *Manager) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path

		if path == "/healthz" || path == "/livez" || path == "/proxy/healthz" || path == "/docs" || path == "/openapi.yaml" {
			next.ServeHTTP(w, r)
			return
		}

		ip := m.ClientIP(r)
		if m.limiter.isBlocked(ip) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"code":"RATE_LIMITED","error":"too many failed authentication attempts"}`))
			return
		}

		authHdr := r.Header.Get("Authorization")
		if authHdr == "" {
			m.RecordAuthFailure(ip, "http", "")
			writeUnauthorized(w)
			return
		}

		// Fast path: check cached Authorization header HMAC
		hk := m.cacheKey(authHdr)
		if cached, ok := m.hdrCache.Load(hk); ok {
			next.ServeHTTP(w, r.WithContext(ContextWithUser(r.Context(), cached.(*User))))
			return
		}

		user, pass, ok := r.BasicAuth()
		if !ok {
			m.RecordAuthFailure(ip, "http", "")
			writeUnauthorized(w)
			return
		}

		principal, err := m.VerifyUserStrict(user, pass)
		if errors.Is(err, ErrAuthSaturated) {
			w.Header().Set("Retry-After", "1")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"code":"AUTH_SATURATED","error":"authentication service temporarily saturated"}`))
			return
		}
		if principal == nil {
			m.RecordAuthFailure(ip, "http", user)
			writeUnauthorized(w)
			return
		}

		m.hdrCache.Store(hk, principal)
		next.ServeHTTP(w, r.WithContext(ContextWithUser(r.Context(), principal)))
	})
}

func writeUnauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", `Basic realm="kairo"`)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = w.Write([]byte(`{"code":"UNAUTHORIZED","error":"unauthorized: invalid kairo credentials"}`))
}
