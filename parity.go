package attos

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
)

type ParityKind string

const (
	ParityKindCheck ParityKind = "check"
	ParityKindTrack ParityKind = "track"
)

type ParityObservation struct {
	Allowed    *bool   `json:"allowed,omitempty"`
	Remaining  *string `json:"remaining,omitempty"`
	Usage      *string `json:"usage,omitempty"`
	StatusCode *int    `json:"status_code,omitempty"`
}

type ParityTraceRecord struct {
	RequestID string             `json:"request_id"`
	Kind      ParityKind         `json:"kind"`
	Request   any                `json:"request"`
	Primary   ParityObservation  `json:"primary"`
	Candidate *ParityObservation `json:"candidate,omitempty"`
}

type ParityRecordSink func(line string, record ParityTraceRecord) error

func FormatParityTraceLine(record ParityTraceRecord) (string, error) {
	b, err := json.Marshal(record)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// NewJSONLFileSink returns a mutex-serialized append-only JSONL file sink compatible with `attos parity`.
func NewJSONLFileSink(filePath string) ParityRecordSink {
	var mu sync.Mutex
	return func(line string, _ ParityTraceRecord) error {
		mu.Lock()
		defer mu.Unlock()
		f, err := os.OpenFile(filePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = f.WriteString(line + "\n")
		return err
	}
}

type ShadowParityOptions struct {
	Sink        ParityRecordSink
	MaxInFlight int
	OnError     func(error)
	OnDrop      func(ParityTraceRecord)
	IDFactory   func() string
}

// ShadowParityClient runs fire-and-forget dual-write comparisons and emits ParityTraceRecord JSONL.
type ShadowParityClient struct {
	sink      ParityRecordSink
	sem       chan struct{}
	onError   func(error)
	onDrop    func(ParityTraceRecord)
	idFactory func() string
	wg        sync.WaitGroup
}

func NewShadowParityClient(opts ShadowParityOptions) *ShadowParityClient {
	maxInFlight := opts.MaxInFlight
	if maxInFlight <= 0 {
		maxInFlight = 256
	}
	idFactory := opts.IDFactory
	if idFactory == nil {
		idFactory = randomUUIDv4
	}
	return &ShadowParityClient{
		sink:      opts.Sink,
		sem:       make(chan struct{}, maxInFlight),
		onError:   opts.OnError,
		onDrop:    opts.OnDrop,
		idFactory: idFactory,
	}
}

func (p *ShadowParityClient) ShadowCheck(
	req BalancesCheckReq,
	primaryFn func() (BalancesCheckResponse, error),
	candidateFn func() (BalancesCheckResponse, error),
) (BalancesCheckResponse, error) {
	return runShadow(p, ParityKindCheck, req, primaryFn, candidateFn, extractCheckObservation)
}

func (p *ShadowParityClient) ShadowTrack(
	req BalancesTrackReq,
	primaryFn func() (BalancesTrackResponse, error),
	candidateFn func() (BalancesTrackResponse, error),
) (BalancesTrackResponse, error) {
	return runShadow(p, ParityKindTrack, req, primaryFn, candidateFn, extractTrackObservation)
}

func runShadow[Req any, Resp any](
	p *ShadowParityClient,
	kind ParityKind,
	req Req,
	primaryFn func() (Resp, error),
	candidateFn func() (Resp, error),
	mapObs func(Resp) ParityObservation,
) (Resp, error) {
	requestID := p.idFactory()

	acquired := false
	select {
	case p.sem <- struct{}{}:
		acquired = true
	default:
	}

	if !acquired {
		primaryRes, primaryErr := primaryFn()
		if p.onDrop != nil {
			var primaryObs ParityObservation
			if primaryErr != nil {
				status := errorToStatus(primaryErr)
				primaryObs = ParityObservation{StatusCode: &status}
			} else {
				primaryObs = mapObs(primaryRes)
			}
			p.onDrop(ParityTraceRecord{
				RequestID: requestID,
				Kind:      kind,
				Request:   req,
				Primary:   primaryObs,
			})
		}
		return primaryRes, primaryErr
	}

	handedOff := false
	defer func() {
		if !handedOff {
			<-p.sem
		}
	}()

	type candOutcome struct {
		resp Resp
		err  error
	}
	candCh := make(chan candOutcome, 1)
	go func() {
		r, e := candidateFn()
		candCh <- candOutcome{resp: r, err: e}
	}()

	primaryRes, primaryErr := primaryFn()
	var primaryObs ParityObservation
	if primaryErr != nil {
		status := errorToStatus(primaryErr)
		primaryObs = ParityObservation{StatusCode: &status}
	} else {
		primaryObs = mapObs(primaryRes)
	}

	handedOff = true
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		defer func() { <-p.sem }()
		out := <-candCh
		var candObs ParityObservation
		if out.err != nil {
			status := errorToStatus(out.err)
			candObs = ParityObservation{StatusCode: &status}
		} else {
			candObs = mapObs(out.resp)
		}
		rec := ParityTraceRecord{
			RequestID: requestID,
			Kind:      kind,
			Request:   req,
			Primary:   primaryObs,
			Candidate: &candObs,
		}
		line, err := FormatParityTraceLine(rec)
		if err != nil {
			if p.onError != nil {
				p.onError(err)
			}
			return
		}
		if err := p.sink(line, rec); err != nil && p.onError != nil {
			p.onError(err)
		}
	}()

	return primaryRes, primaryErr
}

func (p *ShadowParityClient) Flush() {
	p.wg.Wait()
}

func extractCheckObservation(res BalancesCheckResponse) ParityObservation {
	status := 200
	allowed := res.Allowed
	remaining := res.Remaining
	usage := res.Usage
	return ParityObservation{
		Allowed:    &allowed,
		Remaining:  &remaining,
		Usage:      &usage,
		StatusCode: &status,
	}
}

func extractTrackObservation(res BalancesTrackResponse) ParityObservation {
	status := 200
	remaining := res.RemainingAfter
	return ParityObservation{
		Remaining:  &remaining,
		StatusCode: &status,
	}
}

func errorToStatus(err error) int {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return apiErr.Status
	}
	return 500
}

func randomUUIDv4() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

type MigrationPhase string

const (
	MigrationPhaseShadow  MigrationPhase = "shadow"
	MigrationPhaseCutover MigrationPhase = "cutover"
)

type MigrationShadowBridgeOptions struct {
	ShadowParityOptions
	Phase                 MigrationPhase
	ShadowLegacyOnCutover bool
}

// MigrationShadowBridge wraps ShadowParityClient for two-phase migrations:
//   - MigrationPhaseShadow: legacy is authoritative, Attos runs in shadow.
//   - MigrationPhaseCutover: Attos is authoritative, legacy is skipped unless ShadowLegacyOnCutover is true.
type MigrationShadowBridge struct {
	parity                *ShadowParityClient
	shadowLegacyOnCutover bool
	mu                    sync.RWMutex
	phase                 MigrationPhase
}

func NewMigrationShadowBridge(opts MigrationShadowBridgeOptions) *MigrationShadowBridge {
	phase := opts.Phase
	if phase != MigrationPhaseCutover {
		phase = MigrationPhaseShadow
	}
	return &MigrationShadowBridge{
		parity:                NewShadowParityClient(opts.ShadowParityOptions),
		shadowLegacyOnCutover: opts.ShadowLegacyOnCutover,
		phase:                 phase,
	}
}

func (b *MigrationShadowBridge) Phase() MigrationPhase {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.phase
}

func (b *MigrationShadowBridge) SetPhase(next MigrationPhase) {
	if next != MigrationPhaseCutover {
		next = MigrationPhaseShadow
	}
	b.mu.Lock()
	b.phase = next
	b.mu.Unlock()
}

func (b *MigrationShadowBridge) Check(
	req BalancesCheckReq,
	legacyFn func() (BalancesCheckResponse, error),
	attosFn func() (BalancesCheckResponse, error),
) (BalancesCheckResponse, error) {
	if b.Phase() == MigrationPhaseShadow {
		return b.parity.ShadowCheck(req, legacyFn, attosFn)
	}
	if b.shadowLegacyOnCutover {
		return b.parity.ShadowCheck(req, attosFn, legacyFn)
	}
	return attosFn()
}

func (b *MigrationShadowBridge) Track(
	req BalancesTrackReq,
	legacyFn func() (BalancesTrackResponse, error),
	attosFn func() (BalancesTrackResponse, error),
) (BalancesTrackResponse, error) {
	if b.Phase() == MigrationPhaseShadow {
		return b.parity.ShadowTrack(req, legacyFn, attosFn)
	}
	if b.shadowLegacyOnCutover {
		return b.parity.ShadowTrack(req, attosFn, legacyFn)
	}
	return attosFn()
}

func (b *MigrationShadowBridge) Flush() {
	b.parity.Flush()
}
