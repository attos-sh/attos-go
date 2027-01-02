package main

import (
	"context"
	"fmt"
	"os"
	"time"

	attos "github.com/attos-sh/attos-go"
)

const smokeFeature = "sdk_smoke_calls"

func must(cond bool, msg string) {
	if !cond {
		panic(msg)
	}
}

func ptr[T any](v T) *T {
	return &v
}

func waitForCached(client *attos.Client, customerID string, minSeq uint64) {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if client.GetCachedCustomer(customerID, &minSeq) != nil {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	panic(fmt.Sprintf("timed out waiting for cached snapshot for %s at min_seq=%d", customerID, minSeq))
}

func main() {
	if len(os.Args) != 5 {
		fmt.Fprintln(os.Stderr, "usage: smoke <base_url> <api_key> <customer_id> <trace_path>")
		os.Exit(2)
	}
	baseURL, apiKey, customerID, tracePath := os.Args[1], os.Args[2], os.Args[3], os.Args[4]

	client := attos.NewClient(attos.ClientOptions{
		BaseURL: baseURL,
		APIKey:  apiKey,
	})
	defer client.Close()

	ctx := context.Background()
	if _, err := client.GetOrCreateCustomer(ctx, attos.CustomerGetOrCreateReq{ID: customerID}); err != nil {
		panic(err)
	}
	granted, err := client.CreateBalance(ctx, attos.BalancesCreateReq{
		CustomerID: customerID,
		FeatureID:  smokeFeature,
		Amount:     "50",
	}, nil)
	if err != nil {
		panic(err)
	}

	warm, err := client.Check(ctx, attos.BalancesCheckReq{
		CustomerID: customerID,
		FeatureID:  smokeFeature,
		Required:   "5",
	}, nil)
	if err != nil {
		panic(err)
	}
	must(warm.Allowed && warm.Remaining == "50", fmt.Sprintf("unexpected warm check: %+v", warm))

	waitForCached(client, customerID, granted.EventSeq)

	hit1, err := client.Check(ctx, attos.BalancesCheckReq{
		CustomerID: customerID,
		FeatureID:  smokeFeature,
		Required:   "50",
	}, nil)
	if err != nil {
		panic(err)
	}
	must(hit1.ServedBy != nil && *hit1.ServedBy == "cache" && hit1.Allowed && hit1.Remaining == "50", fmt.Sprintf("expected cache hit1: %+v", hit1))

	tracked, err := client.Track(ctx, attos.BalancesTrackReq{
		CustomerID: customerID,
		FeatureID:  smokeFeature,
		Value:      "3",
	}, nil)
	if err != nil {
		panic(err)
	}
	must(tracked.RemainingAfter == "47", fmt.Sprintf("unexpected track: %+v", tracked))

	ryow, err := client.Check(ctx, attos.BalancesCheckReq{
		CustomerID: customerID,
		FeatureID:  smokeFeature,
		Required:   "47",
	}, nil)
	if err != nil {
		panic(err)
	}
	must(ryow.Allowed && ryow.Remaining == "47", fmt.Sprintf("unexpected ryow: %+v", ryow))

	waitForCached(client, customerID, tracked.EventSeq)

	hit2, err := client.Check(ctx, attos.BalancesCheckReq{
		CustomerID: customerID,
		FeatureID:  smokeFeature,
		Required:   "47",
	}, nil)
	if err != nil {
		panic(err)
	}
	must(hit2.ServedBy != nil && *hit2.ServedBy == "cache" && hit2.Allowed && hit2.Remaining == "47", fmt.Sprintf("expected cache hit2: %+v", hit2))

	denied, err := client.Check(ctx, attos.BalancesCheckReq{
		CustomerID: customerID,
		FeatureID:  smokeFeature,
		Required:   "48",
	}, nil)
	if err != nil {
		panic(err)
	}
	must(denied.ServedBy != nil && *denied.ServedBy == "cache" && !denied.Allowed && denied.Remaining == "47", fmt.Sprintf("expected denied hit: %+v", denied))

	cust, err := client.GetCustomer(ctx, attos.CustomerGetReq{ID: customerID})
	if err != nil {
		panic(err)
	}
	must(cust.ID == customerID && cust.Invoices != nil, fmt.Sprintf("unexpected getCustomer: %+v", cust))

	prevOmit, err := client.PreviewAttach(ctx, attos.BillingAttachReq{
		CustomerID: customerID,
		PlanID:     "pro",
		Mode:       "requires_billing_confirmation",
	})
	if err != nil {
		panic(err)
	}
	must(prevOmit.CanAttach && prevOmit.ImmediateTotal == "49" && !prevOmit.Trial.Applied, fmt.Sprintf("unexpected prevOmit: %+v", prevOmit))

	prevNull, err := client.PreviewAttach(ctx, attos.BillingAttachReq{
		CustomerID: customerID,
		PlanID:     "pro",
		Mode:       "requires_billing_confirmation",
		FreeTrial:  attos.Null[attos.FreeTrialReq](),
	})
	if err != nil {
		panic(err)
	}
	must(prevNull.CanAttach && prevNull.ImmediateTotal == "49", fmt.Sprintf("unexpected prevNull: %+v", prevNull))

	prevTrial, err := client.PreviewAttach(ctx, attos.BillingAttachReq{
		CustomerID: customerID,
		PlanID:     "pro",
		Mode:       "immediate",
		FreeTrial:  attos.Some(attos.FreeTrialReq{DurationLength: 7, DurationType: "day"}),
	})
	if err != nil {
		panic(err)
	}
	must(prevTrial.CanAttach && prevTrial.ImmediateTotal == "0" && prevTrial.Trial.Applied, fmt.Sprintf("unexpected prevTrial: %+v", prevTrial))

	parity := attos.NewShadowParityClient(attos.ShadowParityOptions{
		Sink: attos.NewJSONLFileSink(tracePath),
	})
	if _, err := parity.ShadowCheck(
		attos.BalancesCheckReq{CustomerID: customerID, FeatureID: smokeFeature, Required: "10"},
		func() (attos.BalancesCheckResponse, error) {
			return client.Check(ctx, attos.BalancesCheckReq{
				CustomerID: customerID,
				FeatureID:  smokeFeature,
				Required:   "10",
			}, nil)
		},
		func() (attos.BalancesCheckResponse, error) {
			return client.Check(ctx, attos.BalancesCheckReq{
				CustomerID:  customerID,
				FeatureID:   smokeFeature,
				Required:    "10",
				Consistency: ptr("strong"),
			}, nil)
		},
	); err != nil {
		panic(err)
	}
	parity.Flush()

	idem := customerID + "-parity-1"
	if _, err := parity.ShadowTrack(
		attos.BalancesTrackReq{CustomerID: customerID, FeatureID: smokeFeature, Value: "1"},
		func() (attos.BalancesTrackResponse, error) {
			return client.Track(ctx, attos.BalancesTrackReq{
				CustomerID: customerID,
				FeatureID:  smokeFeature,
				Value:      "1",
			}, &attos.RequestOptions{IdempotencyKey: &idem})
		},
		func() (attos.BalancesTrackResponse, error) {
			return client.Track(ctx, attos.BalancesTrackReq{
				CustomerID: customerID,
				FeatureID:  smokeFeature,
				Value:      "1",
			}, &attos.RequestOptions{IdempotencyKey: &idem})
		},
	); err != nil {
		panic(err)
	}
	parity.Flush()
}
