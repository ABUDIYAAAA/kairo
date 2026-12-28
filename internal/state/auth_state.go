package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"
)

var (
	// ErrAuthUserNotFound indicates the target user does not exist in the replicated auth table.
	ErrAuthUserNotFound = errors.New("auth: user not found")

	// ErrCannotDeletePrimaryUser indicates an attempt to delete the cluster's primary root user.
	ErrCannotDeletePrimaryUser = errors.New("auth: cannot delete primary root user")
)

// AuthUserRecord is the canonical Raft-replicated user entry stored inside KVStore
// (isolated outside user KV shards so password hashes never appear in KV reads/ranges/watches).
type AuthUserRecord struct {
	Username     string    `json:"username"`
	PasswordHash string    `json:"password_hash"`
	Role         string    `json:"role"`
	Prefixes     []string  `json:"prefixes,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
}

type replicatedAuthFile struct {
	Version     int              `json:"version"`
	PrimaryUser string           `json:"primary_user"`
	Users       []AuthUserRecord `json:"users"`
}

func (s *KVStore) ensureAuthMapLocked() {
	if s.authUsers != nil {
		return
	}
	s.authUsers = make(map[string]AuthUserRecord)
	if len(s.authData) > 0 {
		s.loadAuthDataLocked(s.authData)
	}
}

func (s *KVStore) loadAuthDataLocked(data []byte) {
	if len(data) == 0 {
		return
	}
	var af replicatedAuthFile
	if err := json.Unmarshal(data, &af); err != nil {
		return
	}
	next := make(map[string]AuthUserRecord, len(af.Users))
	for _, u := range af.Users {
		next[u.Username] = AuthUserRecord{
			Username:     u.Username,
			PasswordHash: u.PasswordHash,
			Role:         u.Role,
			Prefixes:     append([]string(nil), u.Prefixes...),
			CreatedAt:    u.CreatedAt,
		}
	}
	s.authUsers = next
	if af.PrimaryUser != "" {
		s.authPrimaryUser = af.PrimaryUser
	}
}

func (s *KVStore) serializeAuthLocked() []byte {
	list := make([]AuthUserRecord, 0, len(s.authUsers))
	for _, u := range s.authUsers {
		list = append(list, AuthUserRecord{
			Username:     u.Username,
			PasswordHash: u.PasswordHash,
			Role:         u.Role,
			Prefixes:     append([]string(nil), u.Prefixes...),
			CreatedAt:    u.CreatedAt,
		})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Username < list[j].Username })
	b, _ := json.Marshal(replicatedAuthFile{
		Version:     2,
		PrimaryUser: s.authPrimaryUser,
		Users:       list,
	})
	s.authData = b
	return append([]byte(nil), b...)
}

// SeedInitialAuth initializes the in-memory canonical auth table from initial authFileV2 JSON
// if no Raft-replicated auth state has been applied or restored yet.
func (s *KVStore) SeedInitialAuth(data []byte) {
	if len(data) == 0 {
		return
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if len(s.authUsers) == 0 && len(s.authData) == 0 {
		s.authData = append([]byte(nil), data...)
		s.loadAuthDataLocked(s.authData)
	}
}

// ApplyAuthUpsertUser deterministically upserts a single user into the canonical Raft auth table.
func (s *KVStore) ApplyAuthUpsertUser(rec AuthUserRecord) error {
	if rec.Username == "" || rec.PasswordHash == "" {
		return fmt.Errorf("%w: username and password_hash required", ErrInvalidCommand)
	}
	s.writeMu.Lock()
	s.ensureAuthMapLocked()
	s.authUsers[rec.Username] = AuthUserRecord{
		Username:     rec.Username,
		PasswordHash: rec.PasswordHash,
		Role:         rec.Role,
		Prefixes:     append([]string(nil), rec.Prefixes...),
		CreatedAt:    rec.CreatedAt,
	}
	if s.authPrimaryUser == "" {
		s.authPrimaryUser = rec.Username
	}
	payload := s.serializeAuthLocked()
	hook := s.onAuthSync
	s.writeMu.Unlock()

	if hook != nil && len(payload) > 0 {
		hook(payload)
	}
	return nil
}

// ApplyAuthDeleteUser deterministically removes a single non-primary user from the canonical Raft auth table.
func (s *KVStore) ApplyAuthDeleteUser(username string) error {
	if username == "" {
		return fmt.Errorf("%w: username required", ErrInvalidCommand)
	}
	s.writeMu.Lock()
	s.ensureAuthMapLocked()
	if username == s.authPrimaryUser {
		s.writeMu.Unlock()
		return ErrCannotDeletePrimaryUser
	}
	if _, ok := s.authUsers[username]; !ok {
		s.writeMu.Unlock()
		return ErrAuthUserNotFound
	}
	delete(s.authUsers, username)
	payload := s.serializeAuthLocked()
	hook := s.onAuthSync
	s.writeMu.Unlock()

	if hook != nil && len(payload) > 0 {
		hook(payload)
	}
	return nil
}

// ApplyAuthRotatePassword deterministically updates a single user's password hash in the canonical Raft auth table.
func (s *KVStore) ApplyAuthRotatePassword(username, newPasswordHash string) error {
	if username == "" || newPasswordHash == "" {
		return fmt.Errorf("%w: username and password_hash required", ErrInvalidCommand)
	}
	s.writeMu.Lock()
	s.ensureAuthMapLocked()
	rec, ok := s.authUsers[username]
	if !ok {
		s.writeMu.Unlock()
		return ErrAuthUserNotFound
	}
	rec.PasswordHash = newPasswordHash
	s.authUsers[username] = rec
	payload := s.serializeAuthLocked()
	hook := s.onAuthSync
	s.writeMu.Unlock()

	if hook != nil && len(payload) > 0 {
		hook(payload)
	}
	return nil
}
