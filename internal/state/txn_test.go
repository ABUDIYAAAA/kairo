package state

import (
	"errors"
	"testing"
)

func TestKVStoreApplyTxnIfThenElseAndAtomicity(t *testing.T) {
	kv := NewKVStore()
	defer kv.Close()

	a1 := kv.Put("acct/a", "100")
	b1 := kv.Put("acct/b", "50")

	// 1. Successful atomic transfer: If a.version==1 && b.value=="50" && exists(a) -> Then update both.
	res, err := kv.ApplyTxn("client-1", 1, &TxnCommand{
		If: []TxnCompare{
			{Key: "acct/a", Target: CompareVersion, Op: CompareEq, Version: a1.Version},
			{Key: "acct/b", Target: CompareValue, Op: CompareEq, Value: "50"},
			{Key: "acct/a", Target: CompareExists, Op: CompareEq, Exists: true},
		},
		Then: []TxnOp{
			{Op: OpPut, Key: "acct/a", Value: "70"},
			{Op: OpPut, Key: "acct/b", Value: "80"},
			{Op: OpGet, Key: "acct/a"},
		},
		Else: []TxnOp{
			{Op: OpGet, Key: "acct/a"},
		},
	})
	if err != nil {
		t.Fatalf("ApplyTxn failed: %v", err)
	}
	if !res.Succeeded || len(res.Results) != 3 {
		t.Fatalf("expected Succeeded=true with 3 results, got %+v", res)
	}
	if res.Results[2].Item.Value != "70" {
		t.Fatalf("expected GET inside Then to observe updated value 70, got %q", res.Results[2].Item.Value)
	}

	// 2. Raft §8 dedup replay: re-sending (client-1, seq=1) returns cached TxnResult without mutating again.
	replay, err := kv.ApplyTxn("client-1", 1, &TxnCommand{
		If:   []TxnCompare{{Key: "acct/a", Target: CompareVersion, Op: CompareEq, Version: a1.Version}},
		Then: []TxnOp{{Op: OpPut, Key: "acct/a", Value: "0"}},
	})
	if err != nil {
		t.Fatalf("replay ApplyTxn failed: %v", err)
	}
	if !replay.Succeeded || replay.Revision != res.Revision {
		t.Fatalf("expected cached replay result (rev=%d), got %+v", res.Revision, replay)
	}
	gotA, _ := kv.Get("acct/a")
	if gotA.Value != "70" || gotA.Version != 2 {
		t.Fatalf("dedup replay mutated state: got %+v", gotA)
	}

	// 3. Failing predicate runs Else branch without mutating Then keys.
	elseRes, err := kv.ApplyTxn("client-1", 2, &TxnCommand{
		If: []TxnCompare{
			{Key: "acct/b", Target: CompareVersion, Op: CompareEq, Version: b1.Version}, // stale! now v2
		},
		Then: []TxnOp{
			{Op: OpPut, Key: "acct/a", Value: "999"},
		},
		Else: []TxnOp{
			{Op: OpGet, Key: "acct/a"},
			{Op: OpGet, Key: "acct/b"},
			{Op: OpDelete, Key: "acct/missing"},
		},
	})
	if err != nil {
		t.Fatalf("Else ApplyTxn failed: %v", err)
	}
	if elseRes.Succeeded || len(elseRes.Results) != 3 {
		t.Fatalf("expected Succeeded=false with 3 Else results, got %+v", elseRes)
	}
	if elseRes.Results[0].Item.Value != "70" || elseRes.Results[1].Item.Value != "80" || elseRes.Results[2].Found {
		t.Fatalf("unexpected Else results: %+v", elseRes.Results)
	}

	// 4. Dry-run atomicity: if op #2 fails CAS ExpectedVersion, op #1 must NOT be applied.
	badVer := uint64(999)
	_, err = kv.ApplyTxn("", 0, &TxnCommand{
		Then: []TxnOp{
			{Op: OpPut, Key: "acct/a", Value: "corrupted"},
			{Op: OpPut, Key: "acct/b", Value: "corrupted", ExpectedVersion: &badVer},
		},
	})
	if !errors.Is(err, ErrVersionMismatch) {
		t.Fatalf("expected ErrVersionMismatch, got %v", err)
	}
	afterA, _ := kv.Get("acct/a")
	if afterA.Value != "70" {
		t.Fatalf("partial mutation leaked on failed Txn: acct/a=%q", afterA.Value)
	}
}

func TestCommandCodecTxnRoundTrip(t *testing.T) {
	ev := uint64(3)
	orig := Command{
		Op:          OpTxn,
		ClientID:    "c-txn",
		SequenceNum: 42,
		Txn: &TxnCommand{
			If: []TxnCompare{
				{Key: "k1", Target: CompareVersion, Op: CompareGe, Version: 2},
				{Key: "k2", Target: CompareValue, Op: CompareEq, Value: string([]byte{0x00, 0xFF, 0x42})},
				{Key: "k3", Target: CompareExists, Op: CompareEq, Exists: false},
			},
			Then: []TxnOp{
				{Op: OpPut, Key: "k1", Value: "v1", ExpectedVersion: &ev, ExpiresAt: 123456789, LeaseID: 7},
				{Op: OpDelete, Key: "k2"},
			},
			Else: []TxnOp{
				{Op: OpGet, Key: "k1"},
			},
		},
	}

	raw := EncodeCommand(&orig)
	var dec Command
	if err := DecodeCommand(raw, &dec); err != nil {
		t.Fatalf("DecodeCommand(OpTxn) failed: %v", err)
	}
	if dec.Op != OpTxn || dec.ClientID != "c-txn" || dec.SequenceNum != 42 || dec.Txn == nil {
		t.Fatalf("unexpected decoded header: %+v", dec)
	}
	if len(dec.Txn.If) != 3 || dec.Txn.If[1].Value != orig.Txn.If[1].Value {
		t.Fatalf("binary compare value corrupted: %+v", dec.Txn.If)
	}
	if len(dec.Txn.Then) != 2 || *dec.Txn.Then[0].ExpectedVersion != 3 || dec.Txn.Then[0].LeaseID != 7 {
		t.Fatalf("decoded Then mismatch: %+v", dec.Txn.Then)
	}
	if len(dec.Txn.Else) != 1 || dec.Txn.Else[0].Op != OpGet {
		t.Fatalf("decoded Else mismatch: %+v", dec.Txn.Else)
	}
}
