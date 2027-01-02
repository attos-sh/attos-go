package attos_test

import (
	"sync"
	"sync/atomic"
	"testing"

	attos "github.com/attos-sh/attos-go"
)

func TestMigrationShadowBridge(t *testing.T) {
	var mu sync.Mutex
	var records []attos.ParityTraceRecord

	bridge := attos.NewMigrationShadowBridge(attos.MigrationShadowBridgeOptions{
		ShadowParityOptions: attos.ShadowParityOptions{
			Sink: func(_ string, rec attos.ParityTraceRecord) error {
				mu.Lock()
				records = append(records, rec)
				mu.Unlock()
				return nil
			},
			IDFactory: func() string { return "req-1" },
		},
	})

	legacyCheck := attos.BalancesCheckResponse{Allowed: true, Granted: "100", Usage: "10", Remaining: "90", EventSeq: 1}
	attosCheck := attos.BalancesCheckResponse{Allowed: true, Granted: "100", Usage: "12", Remaining: "88", EventSeq: 2}

	if bridge.Phase() != attos.MigrationPhaseShadow {
		t.Fatalf("expected shadow phase, got %s", bridge.Phase())
	}

	got, err := bridge.Check(
		attos.BalancesCheckReq{CustomerID: "c1", FeatureID: "api_calls", Required: "1"},
		func() (attos.BalancesCheckResponse, error) { return legacyCheck, nil },
		func() (attos.BalancesCheckResponse, error) { return attosCheck, nil },
	)
	bridge.Flush()
	if err != nil || got.Remaining != "90" {
		t.Fatalf("unexpected shadow result: %+v err=%v", got, err)
	}

	var legacyCalls atomic.Int32
	bridge.SetPhase(attos.MigrationPhaseCutover)
	cutover, err := bridge.Check(
		attos.BalancesCheckReq{CustomerID: "c1", FeatureID: "api_calls", Required: "1"},
		func() (attos.BalancesCheckResponse, error) {
			legacyCalls.Add(1)
			return legacyCheck, nil
		},
		func() (attos.BalancesCheckResponse, error) { return attosCheck, nil },
	)
	if err != nil || cutover.Remaining != "88" || legacyCalls.Load() != 0 {
		t.Fatalf("unexpected cutover result: %+v err=%v legacyCalls=%d", cutover, err, legacyCalls.Load())
	}

	rb := attos.NewMigrationShadowBridge(attos.MigrationShadowBridgeOptions{
		Phase:                 attos.MigrationPhaseCutover,
		ShadowLegacyOnCutover: true,
		ShadowParityOptions: attos.ShadowParityOptions{
			Sink: func(_ string, rec attos.ParityTraceRecord) error {
				mu.Lock()
				records = append(records, rec)
				mu.Unlock()
				return nil
			},
			IDFactory: func() string { return "req-2" },
		},
	})
	tr, err := rb.Track(
		attos.BalancesTrackReq{CustomerID: "c1", FeatureID: "api_calls", Value: "1"},
		func() (attos.BalancesTrackResponse, error) {
			return attos.BalancesTrackResponse{CreditedFeatureIdx: 1, Deducted: "1", RemainingAfter: "89", EventSeq: 3}, nil
		},
		func() (attos.BalancesTrackResponse, error) {
			return attos.BalancesTrackResponse{CreditedFeatureIdx: 1, Deducted: "1", RemainingAfter: "87", EventSeq: 4}, nil
		},
	)
	rb.Flush()
	if err != nil || tr.RemainingAfter != "87" {
		t.Fatalf("unexpected rollback track result: %+v err=%v", tr, err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(records))
	}
	if *records[0].Primary.Remaining != "90" || *records[0].Candidate.Remaining != "88" {
		t.Fatalf("shadow record mismatch: %+v", records[0])
	}
	if *records[1].Primary.Remaining != "87" || *records[1].Candidate.Remaining != "89" {
		t.Fatalf("cutover rollback record mismatch: %+v", records[1])
	}

	bridge.SetPhase(attos.MigrationPhase("invalid"))
	if bridge.Phase() != attos.MigrationPhaseShadow {
		t.Fatalf("expected invalid phase to normalize to shadow, got %s", bridge.Phase())
	}
}
