package attos_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	attos "github.com/attos-sh/attos-go"
	"github.com/gorilla/websocket"
)

type fakeWSConn struct {
	url     string
	headers http.Header

	mu      sync.Mutex
	sent    []map[string]any
	inbound chan string
	closed  atomic.Bool
}

func newFakeWSConn(url string, headers http.Header) *fakeWSConn {
	return &fakeWSConn{
		url:     url,
		headers: headers.Clone(),
		inbound: make(chan string, 64),
	}
}

func (f *fakeWSConn) Emit(frame any) {
	b, _ := json.Marshal(frame)
	f.inbound <- string(b)
}

func (f *fakeWSConn) ReadText() (string, error) {
	msg, ok := <-f.inbound
	if !ok {
		return "", io.EOF
	}
	return msg, nil
}

func (f *fakeWSConn) WriteText(data string) error {
	var m map[string]any
	_ = json.Unmarshal([]byte(data), &m)
	f.mu.Lock()
	f.sent = append(f.sent, m)
	f.mu.Unlock()
	return nil
}

func (f *fakeWSConn) SentFrames() []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]map[string]any, len(f.sent))
	copy(out, f.sent)
	return out
}

func (f *fakeWSConn) ClearSent() {
	f.mu.Lock()
	f.sent = nil
	f.mu.Unlock()
}

func (f *fakeWSConn) Close() error {
	if f.closed.CompareAndSwap(false, true) {
		close(f.inbound)
	}
	return nil
}

type recordedCall struct {
	Method  string
	Path    string
	Headers http.Header
	Body    map[string]any
}

func ptr[T any](v T) *T {
	return &v
}

func makeSnapshot(eventSeq uint64, validUntilMs *int64, remaining string) attos.StreamCustomerSnapshot {
	fid := "api_calls"
	return attos.StreamCustomerSnapshot{
		RecordingID:     ptr[int64](7),
		EventSeq:        eventSeq,
		CustomerIdx:     100,
		ID:              "c1",
		UpdatedEventSeq: eventSeq,
		ValidUntilMs:    validUntilMs,
		Subscriptions:   []attos.SubscriptionView{},
		Entities:        []attos.StreamEntity{},
		Grants:          []attos.GrantView{},
		Balances: []attos.StreamBalance{
			{
				FeatureIdx:         1,
				FeatureID:          &fid,
				EntityIdx:          0,
				LocalCheckEligible: true,
				Granted:            "100",
				Usage:              "0",
				Held:               "0",
				Remaining:          remaining,
			},
		},
	}
}

func waitUntil(t *testing.T, pred func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !pred() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !pred() {
		t.Fatal("condition timed out")
	}
}

func TestClientLazyCacheRYOWTriStateAndErrors(t *testing.T) {
	var callsMu sync.Mutex
	var calls []recordedCall

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		if len(raw) > 0 {
			_ = json.Unmarshal(raw, &body)
		}
		callsMu.Lock()
		calls = append(calls, recordedCall{Method: r.Method, Path: r.URL.Path, Headers: r.Header.Clone(), Body: body})
		callsMu.Unlock()

		w.Header().Set("content-type", "application/json")
		switch r.URL.Path {
		case "/v1/balances.check":
			if body["customer_id"] == "rejected" {
				w.WriteHeader(402)
				_, _ = w.Write([]byte(`{"error":"command_rejected","reason_code":3003,"detail_code":7}`))
				return
			}
			seq := 10
			if b, ok := body["send_event"].(bool); ok && b {
				seq = 11
			}
			_, _ = fmt.Fprintf(w, `{"allowed":true,"unlimited":false,"granted":"100","usage":"0","remaining":"100","credit_system_idx":0,"replayed":false,"event_seq":%d}`, seq)
		case "/v1/balances.track":
			_, _ = w.Write([]byte(`{"credited_feature_idx":1,"deducted":"15","remaining_after":"85","replayed":false,"event_seq":12}`))
		case "/v1/customers.get":
			_, _ = w.Write([]byte(`{"customer_idx":100,"id":"c2","updated_event_seq":10,"subscriptions":[],"grants":[],"invoices":[{"id":9,"sub_idx":1,"invoice_digest_hex":"aa","stripe_invoice_id":null,"total_amount":"49","event_seq":5,"line_items":[]}]}`))
		case "/v1/billing.attach":
			_, _ = w.Write([]byte(`{"sub_idx":1,"intent_id":2,"status":"active","customer_revision":1,"replayed":false,"event_seq":13}`))
		default:
			w.WriteHeader(404)
			_, _ = w.Write([]byte(`{"error":"not_found","message":"unknown"}`))
		}
	}))
	defer srv.Close()

	var socketsMu sync.Mutex
	var sockets []*fakeWSConn
	nowMs := int64(1_000)

	client := attos.NewClient(attos.ClientOptions{
		BaseURL: srv.URL,
		APIKey:  "sk_live_test",
		NowMs:   func() int64 { return nowMs },
		WebSocketDialer: func(_ctx context.Context, url string, headers http.Header) (attos.WebSocketConn, error) {
			ws := newFakeWSConn(url, headers)
			socketsMu.Lock()
			sockets = append(sockets, ws)
			socketsMu.Unlock()
			return ws, nil
		},
		Cache: &attos.CacheOptions{
			MaxCustomers:    ptr(2),
			ReconnectBaseMs: 25,
			ReconnectMaxMs:  100,
		},
	})
	defer client.Close()

	ctx := context.Background()
	first, err := client.Check(ctx, attos.BalancesCheckReq{CustomerID: "c1", FeatureID: "api_calls", Required: "5"}, nil)
	if err != nil || !first.Allowed {
		t.Fatalf("first check failed: %+v %v", first, err)
	}
	waitUntil(t, func() bool {
		socketsMu.Lock()
		defer socketsMu.Unlock()
		return len(sockets) == 1
	})
	ws := sockets[0]
	if ws.headers.Get("authorization") != "Bearer sk_live_test" {
		t.Fatalf("unexpected ws auth header: %v", ws.headers)
	}

	ws.Emit(map[string]any{
		"type": "hello", "protocol_version": 1, "org_idx": 1, "env": "live", "recording_id": 7, "event_seq": 10, "max_watched_customers": 10000,
	})
	ws.Emit(map[string]any{"type": "snapshot", "customer": makeSnapshot(10, ptr[int64](5_000), "100")})
	waitUntil(t, func() bool { return client.GetCachedCustomer("c1", nil) != nil })

	hit, err := client.Check(ctx, attos.BalancesCheckReq{CustomerID: "c1", FeatureID: "api_calls", Required: "100"}, nil)
	if err != nil || hit.ServedBy == nil || *hit.ServedBy != "cache" {
		t.Fatalf("expected cache hit, got %+v err=%v", hit, err)
	}

	_, err = client.Check(ctx, attos.BalancesCheckReq{
		CustomerID: "c1", FeatureID: "api_calls", Required: "1", SendEvent: ptr(true),
	}, &attos.RequestOptions{IdempotencyKey: ptr("idem-1")})
	if err != nil {
		t.Fatalf("send_event check err: %v", err)
	}

	_, _ = client.Check(ctx, attos.BalancesCheckReq{CustomerID: "c1", FeatureID: "api_calls", Required: "1"}, nil)
	_, _ = client.Check(ctx, attos.BalancesCheckReq{CustomerID: "c1", FeatureID: "api_calls", Required: "1", SendEvent: ptr(true)}, nil)
	_, _ = client.Check(ctx, attos.BalancesCheckReq{
		CustomerID: "c1", FeatureID: "api_calls", Required: "1", Consistency: ptr("strong"),
	}, nil)

	callsMu.Lock()
	if calls[1].Headers.Get("idempotency-key") != "idem-1" {
		t.Fatalf("expected idempotency key header, got %v", calls[1].Headers)
	}
	if calls[2].Body["consistency"] != "eventual" || calls[2].Body["min_seq"] != float64(11) {
		t.Fatalf("expected injected eventual+min_seq=11, got %v", calls[2].Body)
	}
	if _, ok := calls[3].Body["consistency"]; ok {
		t.Fatalf("send_event=true must not inject consistency: %v", calls[3].Body)
	}
	if _, ok := calls[4].Body["min_seq"]; ok {
		t.Fatalf("strong must not inject min_seq: %v", calls[4].Body)
	}
	callsMu.Unlock()

	_, err = client.Track(ctx, attos.BalancesTrackReq{CustomerID: "c1", FeatureID: "api_calls", Value: "15"}, nil)
	if err != nil {
		t.Fatalf("track err: %v", err)
	}
	ws.Emit(map[string]any{"type": "snapshot", "customer": makeSnapshot(12, ptr[int64](5_000), "85")})
	waitUntil(t, func() bool {
		snap := client.GetCachedCustomer("c1", nil)
		return snap != nil && snap.EventSeq == 12
	})

	hit2, err := client.Check(ctx, attos.BalancesCheckReq{CustomerID: "c1", FeatureID: "api_calls", Required: "85"}, nil)
	if err != nil || hit2.ServedBy == nil || *hit2.ServedBy != "cache" || hit2.Remaining != "85" {
		t.Fatalf("expected post-track cache hit, got %+v %v", hit2, err)
	}

	nowMs = 5_000
	_, _ = client.Check(ctx, attos.BalancesCheckReq{CustomerID: "c1", FeatureID: "api_calls", Required: "1"}, nil)
	cust, err := client.GetCustomer(ctx, attos.CustomerGetReq{ID: "c2"})
	if err != nil || len(cust.Invoices) != 1 {
		t.Fatalf("get customer failed: %+v %v", cust, err)
	}

	client.Watch([]string{"c3"}, nil)
	if !reflect.DeepEqual(client.Cache.WatchedIDs(), []string{"c2", "c3"}) {
		t.Fatalf("unexpected watched IDs: %v", client.Cache.WatchedIDs())
	}
	waitUntil(t, func() bool {
		for _, f := range ws.SentFrames() {
			if f["type"] == "unsubscribe" {
				return true
			}
		}
		return false
	})

	// Tri-state free_trial serialization: omitted vs null vs object.
	_, _ = client.AttachBilling(ctx, attos.BillingAttachReq{CustomerID: "c2", PlanID: "pro", Mode: "immediate"}, nil)
	_, _ = client.AttachBilling(ctx, attos.BillingAttachReq{
		CustomerID: "c2", PlanID: "pro", Mode: "immediate", FreeTrial: attos.Null[attos.FreeTrialReq](),
	}, nil)
	_, _ = client.AttachBilling(ctx, attos.BillingAttachReq{
		CustomerID: "c2", PlanID: "pro", Mode: "immediate",
		FreeTrial: attos.Some(attos.FreeTrialReq{DurationLength: 14, DurationType: "day"}),
	}, nil)

	callsMu.Lock()
	n := len(calls)
	if _, has := calls[n-3].Body["free_trial"]; has {
		t.Fatalf("expected omitted free_trial, got %v", calls[n-3].Body)
	}
	if val, has := calls[n-2].Body["free_trial"]; !has || val != nil {
		t.Fatalf("expected explicit null free_trial, got %v", calls[n-2].Body)
	}
	ftObj, _ := calls[n-1].Body["free_trial"].(map[string]any)
	if ftObj["duration_length"] != float64(14) {
		t.Fatalf("expected free_trial duration_length 14, got %v", calls[n-1].Body)
	}
	callsMu.Unlock()

	_, err = client.Check(ctx, attos.BalancesCheckReq{
		CustomerID: "rejected", FeatureID: "api_calls", Required: "1", Consistency: ptr("strong"),
	}, nil)
	var apiErr *attos.APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 402 || apiErr.Code != "command_rejected" || *apiErr.ReasonCode != 3003 || *apiErr.DetailCode != 7 {
		t.Fatalf("unexpected api error: %v", err)
	}
}

func TestStreamChunkingResyncOverflowAndLoopbackHandshake(t *testing.T) {
	overflowCache := attos.NewCustomerStreamCache(&attos.StreamCacheOptions{MaxCustomers: ptr(2)})
	added, evicted := overflowCache.Watch([]string{"c_old", "c_keep1", "c_keep2"})
	if !reflect.DeepEqual(added, []string{"c_keep1", "c_keep2"}) || len(evicted) != 0 {
		t.Fatalf("overflow watch got added=%v evicted=%v", added, evicted)
	}

	cache := attos.NewCustomerStreamCache(&attos.StreamCacheOptions{MaxCustomers: ptr(500)})
	ids := make([]string, 300)
	for i := range ids {
		ids[i] = fmt.Sprintf("c_%d", i)
	}
	cache.Watch(ids)

	var wsPtr atomic.Pointer[fakeWSConn]
	conn := attos.NewStreamConnection(attos.StreamConnectionOptions{
		BaseURL: "https://api.example.com",
		APIKey:  "sk_live_chunk",
		Cache:   cache,
		Dialer: func(_ context.Context, url string, _ http.Header) (attos.WebSocketConn, error) {
			if !strings.HasPrefix(url, "wss://api.example.com/v1/stream") {
				t.Fatalf("unexpected ws url: %s", url)
			}
			f := newFakeWSConn(url, http.Header{})
			wsPtr.Store(f)
			return f, nil
		},
	})
	conn.EnsureConnected()
	waitUntil(t, func() bool {
		f := wsPtr.Load()
		return f != nil && len(f.SentFrames()) == 2
	})
	ws := wsPtr.Load()

	ws.Emit(map[string]any{"type": "hello", "protocol_version": 1, "org_idx": 1, "env": "live", "recording_id": 7, "event_seq": 1, "max_watched_customers": 10000})
	waitUntil(t, cache.IsConnected)

	ws.ClearSent()
	ws.Emit(map[string]any{"type": "catalog_changed", "recording_id": 7, "event_seq": 2})
	waitUntil(t, func() bool { return len(ws.SentFrames()) == 2 })

	ws.ClearSent()
	ws.Emit(map[string]any{"type": "resync_required", "reason": "replica_unavailable", "recording_id": 7, "event_seq": 2})
	waitUntil(t, func() bool { return !cache.IsConnected() })
	if len(ws.SentFrames()) != 0 {
		t.Fatalf("expected no subscribe on replica_unavailable")
	}

	ws.Emit(map[string]any{"type": "resync_required", "reason": "replica_recovered", "recording_id": 7, "event_seq": 4})
	waitUntil(t, func() bool { return cache.IsConnected() && len(ws.SentFrames()) == 2 })

	ws.ClearSent()
	unsubIDs := make([]string, 300)
	for i := range unsubIDs {
		unsubIDs[i] = fmt.Sprintf("u_%d", i)
	}
	conn.SendUnsubscribe(unsubIDs)
	unsubs := ws.SentFrames()
	if len(unsubs) != 2 || len(unsubs[0]["customer_ids"].([]any)) != 256 || len(unsubs[1]["customer_ids"].([]any)) != 44 {
		t.Fatalf("unexpected chunked unsubs: %v", unsubs)
	}
	conn.Close()

	// Real RFC 6455 loopback handshake via gorilla/websocket Upgrader.
	var receivedAuth atomic.Value
	upgrader := websocket.Upgrader{}
	var srvConnsMu sync.Mutex
	var srvConns []*websocket.Conn
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedAuth.Store(r.Header.Get("Authorization"))
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		srvConnsMu.Lock()
		srvConns = append(srvConns, c)
		srvConnsMu.Unlock()
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"hello","protocol_version":1,"org_idx":1,"env":"sandbox","recording_id":1,"event_seq":1,"max_watched_customers":10000}`))
	}))
	defer func() {
		srvConnsMu.Lock()
		for _, c := range srvConns {
			_ = c.Close()
		}
		srvConnsMu.Unlock()
		srv.Close()
	}()

	realCache := attos.NewCustomerStreamCache(nil)
	realConn := attos.NewStreamConnection(attos.StreamConnectionOptions{
		BaseURL: srv.URL,
		APIKey:  "sk_test_ws_hdr",
		Cache:   realCache,
	})
	defer realConn.Close()
	realConn.EnsureConnected()
	waitUntil(t, realCache.IsConnected)
	if got, _ := receivedAuth.Load().(string); got != "Bearer sk_test_ws_hdr" {
		t.Fatalf("unexpected ws auth header: %q", got)
	}
}

func TestShadowParityClient(t *testing.T) {
	dir := t.TempDir()
	tracePath := filepath.Join(dir, "trace.jsonl")
	parity := attos.NewShadowParityClient(attos.ShadowParityOptions{
		Sink:      attos.NewJSONLFileSink(tracePath),
		IDFactory: func() string { return "req-fixed" },
	})

	var candDone atomic.Bool
	primaryRes := attos.BalancesCheckResponse{
		Allowed: true, Unlimited: false, Granted: "100", Usage: "10", Remaining: "90.0", EventSeq: 5,
	}
	got, err := parity.ShadowCheck(
		attos.BalancesCheckReq{CustomerID: "c1", FeatureID: "api_calls", Required: "5"},
		func() (attos.BalancesCheckResponse, error) { return primaryRes, nil },
		func() (attos.BalancesCheckResponse, error) {
			time.Sleep(40 * time.Millisecond)
			candDone.Store(true)
			return attos.BalancesCheckResponse{}, &attos.APIError{Status: 503, Code: "service_unavailable", Message: "down"}
		},
	)
	if err != nil || got.Remaining != "90.0" || candDone.Load() {
		t.Fatalf("shadow check failed or blocked: %+v err=%v done=%v", got, err, candDone.Load())
	}

	_, err = parity.ShadowTrack(
		attos.BalancesTrackReq{CustomerID: "c1", FeatureID: "api_calls", Value: "5"},
		func() (attos.BalancesTrackResponse, error) {
			return attos.BalancesTrackResponse{CreditedFeatureIdx: 1, Deducted: "5", RemainingAfter: "85", EventSeq: 6}, nil
		},
		func() (attos.BalancesTrackResponse, error) {
			return attos.BalancesTrackResponse{CreditedFeatureIdx: 1, Deducted: "5", RemainingAfter: "85.000", EventSeq: 6}, nil
		},
	)
	if err != nil {
		t.Fatalf("shadow track err: %v", err)
	}

	parity.Flush()
	raw, err := os.ReadFile(tracePath)
	if err != nil {
		t.Fatalf("read trace: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 lines, got %d", len(lines))
	}

	// Saturation with MaxInFlight=1 triggers OnDrop without spawning the dropped candidate.
	gate := make(chan struct{})
	var dropped atomic.Int32
	var droppedCandRan atomic.Bool
	sat := attos.NewShadowParityClient(attos.ShadowParityOptions{
		Sink:        func(string, attos.ParityTraceRecord) error { return nil },
		MaxInFlight: 1,
		OnDrop:      func(attos.ParityTraceRecord) { dropped.Add(1) },
	})
	_, _ = sat.ShadowTrack(
		attos.BalancesTrackReq{CustomerID: "s1", FeatureID: "api_calls", Value: "1"},
		func() (attos.BalancesTrackResponse, error) {
			return attos.BalancesTrackResponse{RemainingAfter: "1", EventSeq: 1}, nil
		},
		func() (attos.BalancesTrackResponse, error) {
			<-gate
			return attos.BalancesTrackResponse{RemainingAfter: "1", EventSeq: 1}, nil
		},
	)
	_, _ = sat.ShadowTrack(
		attos.BalancesTrackReq{CustomerID: "s2", FeatureID: "api_calls", Value: "1"},
		func() (attos.BalancesTrackResponse, error) {
			return attos.BalancesTrackResponse{RemainingAfter: "0", EventSeq: 2}, nil
		},
		func() (attos.BalancesTrackResponse, error) {
			droppedCandRan.Store(true)
			return attos.BalancesTrackResponse{RemainingAfter: "0", EventSeq: 2}, nil
		},
	)
	close(gate)
	sat.Flush()
	if dropped.Load() != 1 || droppedCandRan.Load() {
		t.Fatalf("expected 1 drop and droppedCandRan=false, got drops=%d ran=%v", dropped.Load(), droppedCandRan.Load())
	}
}

func TestLeasedTrackZeroSeqDoesNotAdvanceMinSeq(t *testing.T) {
	var mu sync.Mutex
	var calls []recordedCall

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		mu.Lock()
		calls = append(calls, recordedCall{Method: r.Method, Path: r.URL.Path, Headers: r.Header.Clone(), Body: body})
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/balances.track":
			leased := body["consistency"] == "leased" || body["lease"] == true
			if leased {
				_, _ = w.Write([]byte(`{"credited_feature_idx":1,"deducted":"5","remaining":"95","remaining_after":"95","replayed":false,"event_seq":0,"lease_id":"edge_lease:edge-1:1:1:1:0:1:1","lease_pending":true,"served_by":"edge_lease"}`))
				return
			}
			_, _ = w.Write([]byte(`{"credited_feature_idx":1,"deducted":"5","remaining_after":"90","replayed":false,"event_seq":42}`))
		case "/v1/balances.check":
			_, _ = w.Write([]byte(`{"allowed":true,"unlimited":false,"granted":"100","usage":"5","remaining":"95","credit_system_idx":0,"replayed":false,"event_seq":40,"served_by":"replica"}`))
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()

	disabled := false
	client := attos.NewClient(attos.ClientOptions{
		BaseURL: srv.URL,
		APIKey:  "sk_live_test",
		Cache:   &attos.CacheOptions{Enabled: &disabled},
	})
	defer client.Close()

	ctx := context.Background()
	leasedRes, err := client.Track(ctx, attos.BalancesTrackReq{
		CustomerID:  "c_lease",
		FeatureID:   "api_calls",
		Value:       "5",
		Consistency: ptr("leased"),
	}, nil)
	if err != nil {
		t.Fatalf("leased track err: %v", err)
	}
	if leasedRes.EventSeq != 0 || leasedRes.LeasePending == nil || !*leasedRes.LeasePending {
		t.Fatalf("unexpected leased response: %+v", leasedRes)
	}
	if got := client.Cache.RequiredMinSeq("c_lease", nil); got != 0 {
		t.Fatalf("expected min_seq=0 after leased track, got %d", got)
	}

	_, err = client.Check(ctx, attos.BalancesCheckReq{CustomerID: "c_lease", FeatureID: "api_calls", Required: "1"}, nil)
	if err != nil {
		t.Fatalf("check after leased track err: %v", err)
	}
	mu.Lock()
	if _, has := calls[1].Body["min_seq"]; has {
		mu.Unlock()
		t.Fatalf("check after leased track must not inject min_seq, got %v", calls[1].Body)
	}
	mu.Unlock()

	raftRes, err := client.Track(ctx, attos.BalancesTrackReq{
		CustomerID:  "c_lease",
		FeatureID:   "api_calls",
		Value:       "5",
		Consistency: ptr("strong"),
	}, nil)
	if err != nil {
		t.Fatalf("sequenced track err: %v", err)
	}
	if raftRes.EventSeq != 42 || client.Cache.RequiredMinSeq("c_lease", nil) != 42 {
		t.Fatalf("expected min_seq=42 after sequenced track, got seq=%d min_seq=%d", raftRes.EventSeq, client.Cache.RequiredMinSeq("c_lease", nil))
	}

	_, err = client.Check(ctx, attos.BalancesCheckReq{CustomerID: "c_lease", FeatureID: "api_calls", Required: "1"}, nil)
	if err != nil {
		t.Fatalf("check after sequenced track err: %v", err)
	}
	mu.Lock()
	if calls[3].Body["min_seq"] != float64(42) || calls[3].Body["consistency"] != "eventual" {
		mu.Unlock()
		t.Fatalf("expected injected min_seq=42 eventual after sequenced track, got %v", calls[3].Body)
	}
	mu.Unlock()
}

func TestWSRPCMultiplexingConcurrencyPrecisionAndDisconnectSafety(t *testing.T) {
	var callsMu sync.Mutex
	var calls []recordedCall

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		if len(raw) > 0 {
			_ = json.Unmarshal(raw, &body)
		}
		callsMu.Lock()
		calls = append(calls, recordedCall{Method: r.Method, Path: r.URL.Path, Headers: r.Header.Clone(), Body: body})
		callsMu.Unlock()

		w.Header().Set("content-type", "application/json")
		switch r.URL.Path {
		case "/v1/balances.check":
			_, _ = w.Write([]byte(`{"allowed":true,"unlimited":false,"granted":"100","usage":"0","remaining":"100","credit_system_idx":0,"replayed":false,"event_seq":10,"served_by":"replica"}`))
		case "/v1/balances.track":
			_, _ = w.Write([]byte(`{"credited_feature_idx":1,"deducted":"1","remaining_after":"99","replayed":false,"event_seq":15}`))
		default:
			_, _ = w.Write([]byte(`{"ok":true,"event_seq":20}`))
		}
	}))
	defer srv.Close()

	var socketsMu sync.Mutex
	var sockets []*fakeWSConn
	client := attos.NewClient(attos.ClientOptions{
		BaseURL: srv.URL,
		APIKey:  "sk_live_ws_rpc",
		WebSocketDialer: func(_ctx context.Context, url string, headers http.Header) (attos.WebSocketConn, error) {
			f := newFakeWSConn(url, headers)
			socketsMu.Lock()
			sockets = append(sockets, f)
			socketsMu.Unlock()
			return f, nil
		},
		Cache: &attos.CacheOptions{
			EagerConnect:    true,
			ReconnectBaseMs: 20,
			ReconnectMaxMs:  50,
		},
	})
	defer client.Close()

	waitUntil(t, func() bool {
		socketsMu.Lock()
		defer socketsMu.Unlock()
		return len(sockets) == 1
	})
	ws := sockets[0]
	ws.Emit(map[string]any{
		"type":                    "hello",
		"protocol_version":        1,
		"org_idx":                 1,
		"env":                     "live",
		"recording_id":            7,
		"event_seq":               10,
		"max_watched_customers":   10000,
		"rpc_enabled":             true,
		"max_in_flight_requests":  2,
	})
	waitUntil(t, client.Cache.IsConnected)

	ctx := context.Background()
	var wg sync.WaitGroup
	var checkOut attos.BalancesCheckResponse
	var trackOut attos.BalancesTrackResponse
	var checkErr, trackErr error

	wg.Add(2)
	go func() {
		defer wg.Done()
		checkOut, checkErr = client.Check(ctx, attos.BalancesCheckReq{
			CustomerID: "c1", FeatureID: "api_calls", Required: "5",
		}, nil)
	}()
	go func() {
		defer wg.Done()
		trackOut, trackErr = client.Track(ctx, attos.BalancesTrackReq{
			CustomerID: "c1", FeatureID: "api_calls", Value: "3",
		}, &attos.RequestOptions{IdempotencyKey: ptr("go-idem-1")})
	}()

	waitUntil(t, func() bool {
		cnt := 0
		for _, f := range ws.SentFrames() {
			if f["type"] == "request" {
				cnt++
			}
		}
		return cnt == 2
	})

	// 3rd concurrent request overflows max_in_flight_requests=2 and goes over HTTP.
	overflow, err := client.Check(ctx, attos.BalancesCheckReq{
		CustomerID: "c2", FeatureID: "api_calls", Required: "1",
	}, nil)
	if err != nil || overflow.ServedBy == nil || *overflow.ServedBy != "replica" {
		t.Fatalf("overflow check failed: %+v err=%v", overflow, err)
	}

	reqFrames := make(map[string]map[string]any)
	for _, f := range ws.SentFrames() {
		if f["type"] == "request" {
			reqFrames[f["path"].(string)] = f
		}
	}
	if reqFrames["/v1/balances.track"]["idempotency_key"] != "go-idem-1" {
		t.Fatalf("missing idempotency_key: %v", reqFrames["/v1/balances.track"])
	}

	// Verify 64-bit integer precision (> 2^53) in StreamResponseFrame.Body.
	ws.Emit(map[string]any{
		"type":   "response",
		"id":     reqFrames["/v1/balances.track"]["id"],
		"status": 200,
		"body": map[string]any{
			"credited_feature_idx": 1,
			"deducted":             "3",
			"remaining_after":      "97",
			"replayed":             false,
			"event_seq":            uint64(9007199254740993),
		},
	})
	ws.Emit(map[string]any{
		"type":   "response",
		"id":     reqFrames["/v1/balances.check"]["id"],
		"status": 200,
		"body": map[string]any{
			"allowed":           true,
			"unlimited":         false,
			"granted":           "100",
			"usage":             "0",
			"remaining":         "100",
			"credit_system_idx": 0,
			"replayed":          false,
			"event_seq":         10,
			"served_by":         "replica",
		},
	})
	wg.Wait()
	if checkErr != nil || !checkOut.Allowed {
		t.Fatalf("ws check failed: %+v err=%v", checkOut, checkErr)
	}
	if trackErr != nil || trackOut.EventSeq != 9007199254740993 {
		t.Fatalf("ws track failed or lost u64 precision: %+v err=%v", trackOut, trackErr)
	}

	// command_rejected decoding over WS RPC.
	var rejErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, rejErr = client.Track(ctx, attos.BalancesTrackReq{
			CustomerID: "c1", FeatureID: "api_calls", Value: "999",
		}, nil)
	}()
	waitUntil(t, func() bool {
		cnt := 0
		for _, f := range ws.SentFrames() {
			if f["type"] == "request" {
				cnt++
			}
		}
		return cnt == 3
	})
	sent := ws.SentFrames()
	ws.Emit(map[string]any{
		"type":   "response",
		"id":     sent[len(sent)-1]["id"],
		"status": 402,
		"body":   map[string]any{"error": "command_rejected", "reason_code": 3003, "detail_code": 9},
	})
	wg.Wait()
	var apiErr *attos.APIError
	if !errors.As(rejErr, &apiErr) || apiErr.Status != 402 || *apiErr.ReasonCode != 3003 {
		t.Fatalf("expected command_rejected APIError, got %v", rejErr)
	}

	// 429 ws_in_flight_limit triggers HTTP fallback.
	var limRes attos.BalancesCheckResponse
	var limErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		limRes, limErr = client.Check(ctx, attos.BalancesCheckReq{
			CustomerID: "c1", FeatureID: "api_calls", Required: "1",
		}, nil)
	}()
	waitUntil(t, func() bool {
		cnt := 0
		for _, f := range ws.SentFrames() {
			if f["type"] == "request" {
				cnt++
			}
		}
		return cnt == 4
	})
	sent = ws.SentFrames()
	ws.Emit(map[string]any{
		"type":   "response",
		"id":     sent[len(sent)-1]["id"],
		"status": 429,
		"body":   map[string]any{"error": "ws_in_flight_limit", "message": "busy"},
	})
	wg.Wait()
	if limErr != nil || !limRes.Allowed {
		t.Fatalf("ws_in_flight_limit fallback failed: %+v err=%v", limRes, limErr)
	}

	// Oversized frame falls back to HTTP.
	_, err = client.Check(ctx, attos.BalancesCheckReq{
		CustomerID: "c1", FeatureID: "api_calls", Required: "1",
		Properties: map[string]string{"big": strings.Repeat("x", 260*1024)},
	}, nil)
	if err != nil {
		t.Fatalf("oversized fallback failed: %v", err)
	}

	// replica_unavailable disables cache but keeps WS RPC active.
	ws.Emit(map[string]any{
		"type": "resync_required", "reason": "replica_unavailable", "recording_id": 7, "event_seq": 14,
	})
	waitUntil(t, func() bool { return !client.Cache.IsConnected() })

	// Mid-flight disconnect safety: read + keyed retry; un-keyed fails closed.
	var readDiscRes attos.BalancesCheckResponse
	var keyedDiscRes attos.BalancesTrackResponse
	var readDiscErr, keyedDiscErr error
	wg.Add(2)
	go func() {
		defer wg.Done()
		readDiscRes, readDiscErr = client.Check(ctx, attos.BalancesCheckReq{
			CustomerID: "c1", FeatureID: "api_calls", Required: "1",
		}, nil)
	}()
	go func() {
		defer wg.Done()
		keyedDiscRes, keyedDiscErr = client.Track(ctx, attos.BalancesTrackReq{
			CustomerID: "c1", FeatureID: "api_calls", Value: "1",
		}, &attos.RequestOptions{IdempotencyKey: ptr("go-safe-retry")})
	}()
	waitUntil(t, func() bool {
		cnt := 0
		for _, f := range ws.SentFrames() {
			if f["type"] == "request" {
				cnt++
			}
		}
		return cnt == 6
	})
	_ = ws.Close()
	wg.Wait()
	if readDiscErr != nil || !readDiscRes.Allowed || keyedDiscErr != nil || keyedDiscRes.EventSeq != 15 {
		t.Fatalf("disconnect safe retry failed: read=(%+v,%v) keyed=(%+v,%v)", readDiscRes, readDiscErr, keyedDiscRes, keyedDiscErr)
	}

	waitUntil(t, func() bool {
		socketsMu.Lock()
		defer socketsMu.Unlock()
		return len(sockets) >= 2
	})
	ws2 := sockets[1]
	ws2.Emit(map[string]any{
		"type": "hello", "protocol_version": 1, "org_idx": 1, "env": "live", "recording_id": 7, "event_seq": 15, "max_watched_customers": 10000, "rpc_enabled": true,
	})
	waitUntil(t, client.Cache.IsConnected)

	var unkeyedErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, unkeyedErr = client.Track(ctx, attos.BalancesTrackReq{
			CustomerID: "c1", FeatureID: "api_calls", Value: "2",
		}, nil)
	}()
	waitUntil(t, func() bool {
		for _, f := range ws2.SentFrames() {
			if f["type"] == "request" {
				return true
			}
		}
		return false
	})
	_ = ws2.Close()
	wg.Wait()
	if !errors.Is(unkeyedErr, attos.ErrWSDisconnected) {
		t.Fatalf("expected ErrWSDisconnected for un-keyed mutation, got %v", unkeyedErr)
	}

	// Explicit per-call APIKey uses HTTP.
	waitUntil(t, func() bool {
		socketsMu.Lock()
		defer socketsMu.Unlock()
		return len(sockets) >= 3
	})
	ws3 := sockets[2]
	ws3.Emit(map[string]any{
		"type": "hello", "protocol_version": 1, "org_idx": 1, "env": "live", "recording_id": 7, "event_seq": 15, "max_watched_customers": 10000, "rpc_enabled": true,
	})
	waitUntil(t, client.Cache.IsConnected)

	callsMu.Lock()
	beforeHTTP := len(calls)
	callsMu.Unlock()
	_, err = client.Track(ctx, attos.BalancesTrackReq{
		CustomerID: "c1", FeatureID: "api_calls", Value: "1",
	}, &attos.RequestOptions{APIKey: ptr("sk_override")})
	if err != nil {
		t.Fatalf("apiKey override track failed: %v", err)
	}
	callsMu.Lock()
	if len(calls) != beforeHTTP+1 || calls[len(calls)-1].Headers.Get("authorization") != "Bearer sk_override" {
		callsMu.Unlock()
		t.Fatalf("expected HTTP call with override key")
	}
	callsMu.Unlock()

	// WSRPC: false opt-out vs Cache.Enabled: false + WSRPC: true opt-in.
	optOut := attos.NewClient(attos.ClientOptions{
		BaseURL: srv.URL,
		APIKey:  "sk_opt_out",
		WSRPC:   ptr(false),
		WebSocketDialer: func(_ctx context.Context, url string, headers http.Header) (attos.WebSocketConn, error) {
			f := newFakeWSConn(url, headers)
			f.Emit(map[string]any{
				"type": "hello", "protocol_version": 1, "org_idx": 1, "env": "live", "recording_id": 7, "event_seq": 1, "max_watched_customers": 10000, "rpc_enabled": true,
			})
			return f, nil
		},
		Cache: &attos.CacheOptions{EagerConnect: true},
	})
	waitUntil(t, optOut.Cache.IsConnected)
	callsMu.Lock()
	beforeOptOut := len(calls)
	callsMu.Unlock()
	_, err = optOut.Track(ctx, attos.BalancesTrackReq{
		CustomerID: "c1", FeatureID: "api_calls", Value: "1",
	}, nil)
	optOut.Close()
	callsMu.Lock()
	if err != nil || len(calls) != beforeOptOut+1 {
		callsMu.Unlock()
		t.Fatalf("expected WSRPC=false to use HTTP")
	}
	callsMu.Unlock()

	// Real RFC 6455 loopback WS RPC with gorilla/websocket.
	upgrader := websocket.Upgrader{}
	var realSrvConnsMu sync.Mutex
	var realSrvConns []*websocket.Conn
	wsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/stream" {
			w.WriteHeader(500)
			return
		}
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		realSrvConnsMu.Lock()
		realSrvConns = append(realSrvConns, c)
		realSrvConnsMu.Unlock()
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"hello","protocol_version":1,"org_idx":1,"env":"sandbox","recording_id":1,"event_seq":1,"max_watched_customers":10000,"rpc_enabled":true,"max_in_flight_requests":64}`))
		go func() {
			for {
				_, data, err := c.ReadMessage()
				if err != nil {
					return
				}
				var msg map[string]any
				if json.Unmarshal(data, &msg) == nil && msg["type"] == "request" {
					resp, _ := json.Marshal(map[string]any{
						"type":   "response",
						"id":     msg["id"],
						"status": 200,
						"body": map[string]any{
							"credited_feature_idx": 1,
							"deducted":             "4",
							"remaining_after":      "96",
							"replayed":             false,
							"event_seq":            77,
						},
					})
					_ = c.WriteMessage(websocket.TextMessage, resp)
				}
			}
		}()
	}))
	defer func() {
		realSrvConnsMu.Lock()
		for _, c := range realSrvConns {
			_ = c.Close()
		}
		realSrvConnsMu.Unlock()
		wsSrv.Close()
	}()

	disabled := false
	realClient := attos.NewClient(attos.ClientOptions{
		BaseURL: wsSrv.URL,
		APIKey:  "sk_test_go_loop_rpc",
		WSRPC:   ptr(true),
		Cache:   &attos.CacheOptions{Enabled: &disabled, EagerConnect: true},
	})
	defer realClient.Close()

	// Wait briefly for loopback WS hello with rpc_enabled=true.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		res, err := realClient.Track(ctx, attos.BalancesTrackReq{
			CustomerID: "c_loop", FeatureID: "api_calls", Value: "4",
		}, nil)
		if err == nil && res.EventSeq == 77 && res.Deducted == "4" {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for real loopback WS RPC")
}

func TestOutcomeMiddlewareAndAnalyticsMethods(t *testing.T) {
	type rec struct {
		Path string
		Idem string
		Body map[string]any
	}
	var mu sync.Mutex
	var calls []rec

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		if len(raw) > 0 {
			_ = json.Unmarshal(raw, &body)
		}
		mu.Lock()
		calls = append(calls, rec{
			Path: r.URL.Path,
			Idem: r.Header.Get("idempotency-key"),
			Body: body,
		})
		mu.Unlock()
		w.Header().Set("content-type", "application/json")
		switch r.URL.Path {
		case "/v1/balances.check":
			if body["customer_id"] == "denied" {
				_, _ = w.Write([]byte(`{"allowed":false,"unlimited":false,"granted":"0","usage":"0","remaining":"0","credit_system_idx":0,"replayed":false,"event_seq":10,"served_by":"core"}`))
				return
			}
			_, _ = w.Write([]byte(`{"allowed":true,"unlimited":false,"granted":"100","usage":"0","remaining":"100","credit_system_idx":0,"replayed":false,"event_seq":10,"served_by":"core"}`))
		case "/v1/balances.reserve":
			exp := int64(0)
			if v, ok := body["expires_at_ms"].(float64); ok {
				exp = int64(v)
			}
			_, _ = fmt.Fprintf(w, `{"lock_id":9,"credited_feature_idx":1,"reserved_grant":"10","expires_at_ms":%d,"replayed":false,"event_seq":11}`, exp)
		case "/v1/balances.track_tokens":
			_, _ = w.Write([]byte(`{"credited_feature_idx":1,"deducted":"2","remaining_after":"98","replayed":false,"event_seq":12}`))
		case "/v1/balances.finalize":
			if body["action"] == "release" {
				_, _ = w.Write([]byte(`{"lock_id":9,"reason":"released","credited_feature_idx":1,"confirmed_grant":"0","released_grant":"10","replayed":false,"event_seq":13}`))
				return
			}
			_, _ = w.Write([]byte(`{"lock_id":9,"reason":"confirmed","credited_feature_idx":1,"confirmed_grant":"10","released_grant":"0","replayed":false,"event_seq":13}`))
		default:
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	defer srv.Close()

	disabled := false
	client := attos.NewClient(attos.ClientOptions{
		BaseURL: srv.URL,
		APIKey:  "sk_test_go_outcome",
		Cache:   &attos.CacheOptions{Enabled: &disabled},
	})
	defer client.Close()

	ctx := context.Background()

	// 1. WithReservation sends check -> reserve -> track_tokens -> finalize(confirm) with deterministic keys.
	receipt, err := attos.WithReservation(ctx, client, attos.OutcomeOptions{
		CustomerID: "c1",
		FeatureID:  "ai_credits",
		LockKey:    "lk_1",
		Required:   "10",
		Precheck:   true,
	}, func(ctx context.Context, oc *attos.OutcomeContext) (string, error) {
		_, err := oc.TrackTokens(ctx, attos.BalancesTrackTokensReq{
			ModelID:     "gpt-4o",
			InputTokens: ptr(uint64(100)),
		}, nil)
		return "resolved", err
	})
	if err != nil || receipt.Value != "resolved" || len(receipt.TokenUsages) != 1 {
		t.Fatalf("WithReservation failed: %+v err=%v", receipt, err)
	}
	mu.Lock()
	if len(calls) != 4 ||
		calls[0].Path != "/v1/balances.check" ||
		calls[1].Path != "/v1/balances.reserve" || calls[1].Idem != "outcome:lk_1:reserve" ||
		calls[2].Path != "/v1/balances.track_tokens" || calls[2].Idem != "outcome:lk_1:tokens:1" ||
		calls[3].Path != "/v1/balances.finalize" || calls[3].Idem != "outcome:lk_1:finalize" ||
		calls[3].Body["action"] != "confirm" {
		mu.Unlock()
		t.Fatalf("unexpected WithReservation call sequence: %+v", calls)
	}
	calls = nil
	mu.Unlock()

	// 2. RunOutcome supports OverrideValue and Billable=false -> release.
	_, err = attos.RunOutcome(ctx, client, attos.OutcomeOptions{
		CustomerID: "c1",
		FeatureID:  "ai_credits",
		LockKey:    "lk_ov",
		Required:   "10",
	}, func(_ context.Context, _ *attos.OutcomeContext) (attos.OutcomeResult[string], error) {
		return attos.OutcomeResult[string]{Value: "ok", OverrideValue: ptr("3")}, nil
	})
	if err != nil {
		t.Fatalf("RunOutcome override err: %v", err)
	}
	_, err = attos.RunOutcome(ctx, client, attos.OutcomeOptions{
		CustomerID: "c1",
		FeatureID:  "ai_credits",
		LockKey:    "lk_rel",
		Required:   "10",
	}, func(_ context.Context, _ *attos.OutcomeContext) (attos.OutcomeResult[string], error) {
		return attos.OutcomeResult[string]{Value: "escalated", Billable: ptr(false)}, nil
	})
	if err != nil {
		t.Fatalf("RunOutcome non-billable err: %v", err)
	}
	mu.Lock()
	if len(calls) != 4 || calls[1].Body["override_value"] != "3" || calls[3].Body["action"] != "release" {
		mu.Unlock()
		t.Fatalf("unexpected override/release calls: %+v", calls)
	}
	calls = nil
	mu.Unlock()

	// 3. Callback error triggers best-effort finalize(action="release").
	boom := errors.New("agent_failed")
	_, err = attos.WithReservation(ctx, client, attos.OutcomeOptions{
		CustomerID: "c1",
		FeatureID:  "ai_credits",
		LockKey:    "lk_err",
		Required:   "10",
	}, func(_ context.Context, _ *attos.OutcomeContext) (string, error) {
		return "", boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("expected boom error, got %v", err)
	}
	mu.Lock()
	if len(calls) != 2 || calls[1].Path != "/v1/balances.finalize" || calls[1].Body["action"] != "release" {
		mu.Unlock()
		t.Fatalf("expected release on error, got %+v", calls)
	}
	calls = nil
	mu.Unlock()

	// 4. Precheck denial returns *OutcomeDeniedError without calling reserve.
	_, err = attos.WithReservation(ctx, client, attos.OutcomeOptions{
		CustomerID: "denied",
		FeatureID:  "ai_credits",
		LockKey:    "lk_denied",
		Required:   "10",
		Precheck:   true,
	}, func(_ context.Context, _ *attos.OutcomeContext) (string, error) {
		return "unreachable", nil
	})
	var deniedErr *attos.OutcomeDeniedError
	if !errors.As(err, &deniedErr) {
		t.Fatalf("expected *OutcomeDeniedError, got %v", err)
	}
	mu.Lock()
	if len(calls) != 1 || calls[0].Path != "/v1/balances.check" {
		mu.Unlock()
		t.Fatalf("expected only precheck call on denial, got %+v", calls)
	}
	calls = nil
	mu.Unlock()

	// 5. All 5 analytics methods hit expected routes.
	_, _ = client.UpsertAnalyticsRates(ctx, attos.AnalyticsRatesUpsertReq{
		Rates: []attos.AnalyticsRateUpsertItem{{Kind: "provider_cost", FeatureID: "tokens", UnitAmount: "0.5"}},
	})
	_, _ = client.ListAnalyticsRates(ctx, attos.AnalyticsRatesListReq{})
	_, _ = client.QueryMargin(ctx, attos.AnalyticsMarginReq{FromMs: 1, ToMs: 2})
	_, _ = client.QueryRunway(ctx, attos.AnalyticsRunwayReq{})
	_, _ = client.RunBacktest(ctx, attos.AnalyticsBacktestReq{Candidates: []attos.BacktestCandidate{}})
	_, _ = client.PreviewChangePlan(ctx, attos.BillingPreviewChangePlanReq{CustomerID: "c1", SubIdx: 1, PlanID: "pro"})
	_, _ = client.SettleInvoice(ctx, attos.InvoicesSettleReq{
		CustomerID:          "c1",
		InvoiceID:           ptr(int64(42)),
		SettlementRail:      ptr("ach"),
		SettlementReference: ptr("ACH-123"),
	}, nil)
	_, _ = client.GetTrustTiers(ctx)
	_, _ = client.SetTrustTiers(ctx, attos.BillingTrustTiersSetReq{Enabled: true})
	_, _ = client.Receivables(ctx, attos.AnalyticsReceivablesReq{Limit: ptr(int64(10))})
	_, _ = client.ListSettlementProviders(ctx)
	_, _ = client.ConnectSettlementProvider(ctx, attos.OrgSettlementConnectRequest{
		Provider: "showback",
		Config:   map[string]any{"auto_settle_showback": true},
	})
	_, _ = client.DisconnectSettlementProvider(ctx, attos.OrgSettlementDisconnectRequest{Provider: "showback"})
	_, _ = client.SetSettlementSettings(ctx, attos.OrgSettlementSettingsSetRequest{
		DefaultProvider: ptr(attos.SettlementProviderName("stripe")),
	})
	_, _ = client.SetCustomerBillingProfile(ctx, attos.CustomerBillingProfileSetRequest{
		CustomerID:         "c1",
		SettlementProvider: ptr("invoice_bank"),
	})
	_, _ = client.ExportErpJournal(ctx, attos.AnalyticsErpJournalRequest{FromMs: 0, ToMs: 1000})
	_, _ = client.GetRoutingPolicy(ctx)
	_, _ = client.SetRoutingPolicy(ctx, attos.OrgRoutingSetRequest{
		Policy: attos.OrgRoutingPolicy{
			Enabled:              true,
			Objective:            "max_net_revenue",
			FailoverEnabled:      true,
			MaxFailoverAttempts:  2,
			DefaultAuthRateBps:   9600,
			AuthRatePriorWeight:  20,
			Rules:                []attos.RoutingRule{},
			FeeSchedules:         []attos.FeeScheduleEntry{},
			FallbackOrder:        []attos.SettlementProviderName{"stripe", "whop", "adyen", "invoice_bank"},
		},
	})
	_, _ = client.SimulateRouting(ctx, attos.OrgRoutingSimulateRequest{Amount: "50", Currency: ptr("USD"), Rail: ptr("card")})
	_, _ = client.RoutingSavings(ctx, attos.AnalyticsRoutingSavingsRequest{Limit: ptr(int64(10))})
	_, _ = client.CreateCheckoutSession(ctx, attos.BillingCheckoutSessionReq{
		CustomerID: "c1",
		Mode:       "subscription",
		SuccessURL: "https://app.example.com/ok",
		CancelURL:  "https://app.example.com/cancel",
	}, nil)
	_, _ = client.CreatePortalSession(ctx, attos.BillingPortalSessionReq{
		CustomerID: "c1",
		ReturnURL:  "https://app.example.com/billing",
	}, nil)
	_, _ = client.CreateCustomerSessionToken(ctx, attos.CustomersSessionTokenReq{CustomerID: "c1"})
	_, _ = client.ListWebhooks(ctx)
	_, _ = client.CreateWebhook(ctx, attos.OrgWebhookCreateReq{
		URL:    "https://example.com/hook",
		Events: []string{"invoice.settled"},
	})
	_, _ = client.DeleteWebhook(ctx, attos.OrgWebhookDeleteReq{WebhookID: "whk_1"})
	_, _ = client.ListWebhookDeliveries(ctx, attos.OrgWebhookDeliveriesReq{})
	_, _ = client.CreateAdjustment(ctx, attos.BillingAdjustmentCreateReq{
		CustomerID: "c1",
		FeatureID:  "ai_credits",
		Kind:       "credit_memo",
		Amount:     "10",
		Reason:     "SLA credit",
	}, nil)
	_, _ = client.ListAdjustments(ctx, attos.BillingAdjustmentListReq{})

	mu.Lock()
	gotPaths := make([]string, len(calls))
	for i, c := range calls {
		gotPaths[i] = c.Path
	}
	mu.Unlock()
	wantPaths := []string{
		"/v1/analytics.rates.upsert",
		"/v1/analytics.rates.list",
		"/v1/analytics.margin",
		"/v1/analytics.runway",
		"/v1/analytics.backtest",
		"/v1/billing.preview_change_plan",
		"/v1/invoices.settle",
		"/v1/billing.trust_tiers.get",
		"/v1/billing.trust_tiers.set",
		"/v1/analytics.receivables",
		"/v1/org.settlement.list",
		"/v1/org.settlement.connect",
		"/v1/org.settlement.disconnect",
		"/v1/org.settlement.settings.set",
		"/v1/customers.billing_profile.set",
		"/v1/analytics.erp_journal",
		"/v1/org.routing.get",
		"/v1/org.routing.set",
		"/v1/org.routing.simulate",
		"/v1/analytics.routing_savings",
		"/v1/billing.checkout_session",
		"/v1/billing.portal_session",
		"/v1/customers.session_token",
		"/v1/org.webhooks.list",
		"/v1/org.webhooks.create",
		"/v1/org.webhooks.delete",
		"/v1/org.webhooks.deliveries",
		"/v1/billing.adjustments.create",
		"/v1/billing.adjustments.list",
	}
	if !reflect.DeepEqual(gotPaths, wantPaths) {
		t.Fatalf("analytics paths mismatch: got=%v want=%v", gotPaths, wantPaths)
	}
}
