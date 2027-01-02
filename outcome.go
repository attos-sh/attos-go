package attos

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
)

type OutcomeDeniedError struct {
	CheckResponse BalancesCheckResponse
}

func (e *OutcomeDeniedError) Error() string {
	return fmt.Sprintf("outcome precheck denied (remaining=%s, granted=%s)", e.CheckResponse.Remaining, e.CheckResponse.Granted)
}

type OutcomeOptions struct {
	CustomerID           string
	EntityID             *string
	FeatureID            string
	LockKey              string
	Required             DecimalQuanta
	TTLMs                int64
	OnTimeout            LockTimeoutAction
	OverageBehavior      *OverageBehavior
	Properties           PropertiesMap
	Precheck             bool
	IdempotencyKeyPrefix string
}

type OutcomeResult[T any] struct {
	Value         T
	Billable      *bool
	Action        FinalizeLockAction
	OverrideValue *string
}

type OutcomeContext struct {
	client          *Client
	opts            OutcomeOptions
	prefix          string
	Reservation     BalancesReserveResponse
	tokenSeq        atomic.Uint64
	tokenUsagesMu   sync.Mutex
	tokenUsagesList []BalancesTrackResponse
}

func (c *OutcomeContext) TrackTokens(ctx context.Context, req BalancesTrackTokensReq, opts *RequestOptions) (BalancesTrackResponse, error) {
	seq := c.tokenSeq.Add(1)
	if req.CustomerID == "" {
		req.CustomerID = c.opts.CustomerID
	}
	if req.EntityID == nil && c.opts.EntityID != nil {
		req.EntityID = c.opts.EntityID
	}
	if req.FeatureID == "" {
		req.FeatureID = c.opts.FeatureID
	}
	if req.OverageBehavior == nil && c.opts.OverageBehavior != nil {
		req.OverageBehavior = c.opts.OverageBehavior
	}
	callOpts := RequestOptions{}
	if opts != nil {
		callOpts = *opts
	}
	if callOpts.IdempotencyKey == nil {
		idem := fmt.Sprintf("%s:tokens:%d", c.prefix, seq)
		callOpts.IdempotencyKey = &idem
	}
	res, err := c.client.TrackTokens(ctx, req, &callOpts)
	if err == nil {
		c.tokenUsagesMu.Lock()
		c.tokenUsagesList = append(c.tokenUsagesList, res)
		c.tokenUsagesMu.Unlock()
	}
	return res, err
}

func (c *OutcomeContext) TokenUsages() []BalancesTrackResponse {
	c.tokenUsagesMu.Lock()
	defer c.tokenUsagesMu.Unlock()
	out := make([]BalancesTrackResponse, len(c.tokenUsagesList))
	copy(out, c.tokenUsagesList)
	return out
}

type OutcomeReceipt[T any] struct {
	Value        T
	Reservation  BalancesReserveResponse
	Finalization BalancesFinalizeResponse
	TokenUsages  []BalancesTrackResponse
}

func RunOutcome[T any](
	ctx context.Context,
	client *Client,
	opts OutcomeOptions,
	fn func(ctx context.Context, oc *OutcomeContext) (OutcomeResult[T], error),
) (OutcomeReceipt[T], error) {
	var zero OutcomeReceipt[T]
	prefix := opts.IdempotencyKeyPrefix
	if prefix == "" {
		prefix = "outcome:" + opts.LockKey
	}
	ttlMs := opts.TTLMs
	if ttlMs <= 0 {
		ttlMs = 60_000
	}
	onTimeout := opts.OnTimeout
	if onTimeout == "" {
		onTimeout = "release"
	}

	if opts.Precheck {
		chk, err := client.Check(ctx, BalancesCheckReq{
			CustomerID:      opts.CustomerID,
			EntityID:        opts.EntityID,
			FeatureID:       opts.FeatureID,
			Required:        opts.Required,
			OverageBehavior: opts.OverageBehavior,
			Properties:      opts.Properties,
		}, nil)
		if err != nil {
			return zero, err
		}
		if !chk.Allowed {
			return zero, &OutcomeDeniedError{CheckResponse: chk}
		}
	}

	reserveIdem := prefix + ":reserve"
	reservation, err := client.Reserve(ctx, BalancesReserveReq{
		CustomerID:      opts.CustomerID,
		EntityID:        opts.EntityID,
		FeatureID:       opts.FeatureID,
		LockKey:         opts.LockKey,
		Required:        opts.Required,
		ExpiresAtMs:     client.nowMs() + ttlMs,
		OnTimeout:       onTimeout,
		OverageBehavior: opts.OverageBehavior,
		Properties:      opts.Properties,
	}, &RequestOptions{IdempotencyKey: &reserveIdem})
	if err != nil {
		return zero, err
	}

	oc := &OutcomeContext{
		client:      client,
		opts:        opts,
		prefix:      prefix,
		Reservation: reservation,
	}

	finalizeIdem := prefix + ":finalize"
	res, workErr := fn(ctx, oc)
	if workErr != nil {
		_, _ = client.Finalize(ctx, BalancesFinalizeReq{
			CustomerID: opts.CustomerID,
			LockKey:    opts.LockKey,
			Action:     "release",
		}, &RequestOptions{IdempotencyKey: &finalizeIdem})
		return zero, workErr
	}

	action := res.Action
	if action == "" {
		if res.Billable != nil && !*res.Billable {
			action = "release"
		} else {
			action = "confirm"
		}
	}
	var overridePtr *string
	if action == "confirm" {
		overridePtr = res.OverrideValue
	}

	finalization, err := client.Finalize(ctx, BalancesFinalizeReq{
		CustomerID:    opts.CustomerID,
		LockKey:       opts.LockKey,
		Action:        action,
		OverrideValue: overridePtr,
	}, &RequestOptions{IdempotencyKey: &finalizeIdem})
	if err != nil {
		return zero, err
	}

	return OutcomeReceipt[T]{
		Value:        res.Value,
		Reservation:  reservation,
		Finalization: finalization,
		TokenUsages:  oc.TokenUsages(),
	}, nil
}

func WithReservation[T any](
	ctx context.Context,
	client *Client,
	opts OutcomeOptions,
	fn func(ctx context.Context, oc *OutcomeContext) (T, error),
) (OutcomeReceipt[T], error) {
	return RunOutcome(ctx, client, opts, func(ctx context.Context, oc *OutcomeContext) (OutcomeResult[T], error) {
		val, err := fn(ctx, oc)
		if err != nil {
			var zeroT T
			return OutcomeResult[T]{Value: zeroT}, err
		}
		return OutcomeResult[T]{Value: val, Action: "confirm"}, nil
	})
}
