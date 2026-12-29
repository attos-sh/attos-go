package attos_test

import (
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	attos "github.com/attos-sh/attos-go"
)

type conformanceSuite struct {
	Version     int `json:"version"`
	QuantaCases struct {
		Valid   [][]string `json:"valid"`
		Invalid []string   `json:"invalid"`
	} `json:"quanta_cases"`
	Scenarios []conformanceScenario `json:"scenarios"`
}

type conformanceScenario struct {
	Name         string            `json:"name"`
	MaxCustomers int               `json:"max_customers"`
	Steps        []json.RawMessage `json:"steps"`
}

func TestConformanceSuite(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("conformance", "stream-cache.json"))
	if err != nil {
		raw, err = os.ReadFile(filepath.Join("..", "conformance", "stream-cache.json"))
	}
	if err != nil {
		t.Fatalf("read conformance suite: %v", err)
	}
	var suite conformanceSuite
	if err := json.Unmarshal(raw, &suite); err != nil {
		t.Fatalf("parse conformance suite: %v", err)
	}
	if suite.Version != 1 {
		t.Fatalf("unexpected conformance version %d", suite.Version)
	}

	t.Run("quanta_cases", func(t *testing.T) {
		for _, pair := range suite.QuantaCases.Valid {
			got, ok := attos.ParseQuanta(pair[0])
			if !ok {
				t.Fatalf("expected valid quanta for %q", pair[0])
			}
			want, _ := new(big.Int).SetString(pair[1], 10)
			if got.Cmp(want) != 0 {
				t.Fatalf("ParseQuanta(%q) = %s, want %s", pair[0], got.String(), want.String())
			}
		}
		for _, bad := range suite.QuantaCases.Invalid {
			if _, ok := attos.ParseQuanta(bad); ok {
				t.Fatalf("expected invalid quanta for %q", bad)
			}
		}
	})

	for _, scenario := range suite.Scenarios {
		t.Run(scenario.Name, func(t *testing.T) {
			maxCust := scenario.MaxCustomers
			cache := attos.NewCustomerStreamCache(&attos.StreamCacheOptions{
				MaxCustomers: &maxCust,
			})
			for idx, rawStep := range scenario.Steps {
				var step map[string]json.RawMessage
				if err := json.Unmarshal(rawStep, &step); err != nil {
					t.Fatalf("step %d decode: %v", idx, err)
				}
				var op string
				_ = json.Unmarshal(step["op"], &op)
				ctx := fmt.Sprintf("%s step[%d] (%s)", scenario.Name, idx, op)

				switch op {
				case "frame":
					var frame attos.StreamServerFrame
					if err := json.Unmarshal(step["frame"], &frame); err != nil {
						t.Fatalf("%s: unmarshal frame: %v", ctx, err)
					}
					cache.ApplyServerFrame(frame)

				case "watch":
					var s struct {
						CustomerIDs   []string `json:"customer_ids"`
						ExpectEvicted []string `json:"expect_evicted"`
					}
					if err := json.Unmarshal(rawStep, &s); err != nil {
						t.Fatalf("%s: %v", ctx, err)
					}
					_, evicted := cache.Watch(s.CustomerIDs)
					if step["expect_evicted"] != nil {
						if evicted == nil {
							evicted = []string{}
						}
						if !reflect.DeepEqual(evicted, s.ExpectEvicted) {
							t.Fatalf("%s: evicted=%v want %v", ctx, evicted, s.ExpectEvicted)
						}
					}

				case "watch_range":
					var s struct {
						Prefix string `json:"prefix"`
						Count  int    `json:"count"`
					}
					_ = json.Unmarshal(rawStep, &s)
					ids := make([]string, s.Count)
					for i := 0; i < s.Count; i++ {
						ids[i] = fmt.Sprintf("%s%d", s.Prefix, i)
					}
					cache.Watch(ids)

				case "mutation":
					var s struct {
						CustomerID string `json:"customer_id"`
						EventSeq   uint64 `json:"event_seq"`
					}
					_ = json.Unmarshal(rawStep, &s)
					cache.NoteMutationSeq(s.CustomerID, s.EventSeq)

				case "check":
					var s struct {
						NowMs          int64                       `json:"now_ms"`
						IdempotencyKey *string                     `json:"idempotency_key"`
						Request        attos.BalancesCheckReq `json:"request"`
						Expect         struct {
							Hit       bool   `json:"hit"`
							Allowed   bool   `json:"allowed"`
							Remaining string `json:"remaining"`
							EventSeq  uint64 `json:"event_seq"`
						} `json:"expect"`
					}
					if err := json.Unmarshal(rawStep, &s); err != nil {
						t.Fatalf("%s: %v", ctx, err)
					}
					var opts *attos.RequestOptions
					if s.IdempotencyKey != nil {
						opts = &attos.RequestOptions{IdempotencyKey: s.IdempotencyKey}
					}
					got := cache.EvaluateLocalCheck(s.Request, opts, s.NowMs)
					if !s.Expect.Hit {
						if got != nil {
							t.Fatalf("%s: expected cache miss, got %+v", ctx, *got)
						}
					} else {
						if got == nil {
							t.Fatalf("%s: expected cache hit", ctx)
						}
						if got.Allowed != s.Expect.Allowed || got.Remaining != s.Expect.Remaining || got.EventSeq != s.Expect.EventSeq {
							t.Fatalf("%s: got %+v", ctx, *got)
						}
						if got.ServedBy == nil || *got.ServedBy != "cache" {
							t.Fatalf("%s: expected served_by=cache", ctx)
						}
					}

				case "get_cached":
					var s struct {
						NowMs      int64  `json:"now_ms"`
						CustomerID string `json:"customer_id"`
						ExpectHit  bool   `json:"expect_hit"`
					}
					_ = json.Unmarshal(rawStep, &s)
					snap := cache.GetCachedCustomer(s.CustomerID, s.NowMs, nil)
					if (snap != nil) != s.ExpectHit {
						t.Fatalf("%s: hit=%v want %v", ctx, snap != nil, s.ExpectHit)
					}

				case "expect_watched":
					var s struct {
						CustomerIDs []string `json:"customer_ids"`
					}
					_ = json.Unmarshal(rawStep, &s)
					got := cache.WatchedIDs()
					if !reflect.DeepEqual(got, s.CustomerIDs) {
						t.Fatalf("%s: watched=%v want %v", ctx, got, s.CustomerIDs)
					}

				case "expect_min_seq":
					var s struct {
						CustomerID string `json:"customer_id"`
						MinSeq     uint64 `json:"min_seq"`
					}
					_ = json.Unmarshal(rawStep, &s)
					if got := cache.RequiredMinSeq(s.CustomerID, nil); got != s.MinSeq {
						t.Fatalf("%s: min_seq=%d want %d", ctx, got, s.MinSeq)
					}

				case "expect_subscribe_chunks":
					var s struct {
						Sizes []int  `json:"sizes"`
						First string `json:"first"`
						Last  string `json:"last"`
					}
					_ = json.Unmarshal(rawStep, &s)
					chunks := cache.SubscribeChunks(nil)
					sizes := make([]int, len(chunks))
					for i, ch := range chunks {
						sizes[i] = len(ch)
					}
					if !reflect.DeepEqual(sizes, s.Sizes) {
						t.Fatalf("%s: chunk sizes=%v want %v", ctx, sizes, s.Sizes)
					}
					if chunks[0][0] != s.First || chunks[len(chunks)-1][len(chunks[len(chunks)-1])-1] != s.Last {
						t.Fatalf("%s: chunk bounds mismatch", ctx)
					}

				case "disconnect":
					cache.MarkDisconnected()

				case "expect_reconnect_query":
					var s struct {
						Query string `json:"query"`
					}
					_ = json.Unmarshal(rawStep, &s)
					if got := cache.ReconnectQuery(); got != s.Query {
						t.Fatalf("%s: reconnectQuery=%q want %q", ctx, got, s.Query)
					}

				default:
					t.Fatalf("%s: unknown op %q", ctx, op)
				}
			}
		})
	}
}
