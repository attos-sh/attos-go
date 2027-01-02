# Attos Go SDK (`github.com/attos-sh/attos-go`)

Deterministic sub-millisecond credit, entitlement, and usage metering client for [Attos](https://attos.sh) (`Go >= 1.22`, exact `*math/big.Int` `10^9` quanta math, generic `Optional[T]` tri-state helpers, mutex-safe `CustomerStreamCache`, and fail-closed HTTP fallback).

- Docs & Agent Reference: https://attos.sh · https://docs.attos.sh/sdks/go/ · https://attos.sh/llms.txt
- Repository: https://github.com/attos-sh/attos-go
- Instant Sandbox & MCP: `POST https://api.attos.sh/v1/agent.provision` (`{}`) · Hosted MCP: `https://api.attos.sh/mcp` · Agent rules: `attos init --agent-rules`

## Install

```sh
go get github.com/attos-sh/attos-go@latest
```

## Quickstart

```go
package main

import (
	"context"
	"os"

	attos "github.com/attos-sh/attos-go"
)

func main() {
	client := attos.NewClient(attos.ClientOptions{
		BaseURL: "https://api.attos.sh",
		APIKey:  os.Getenv("ATTOS_API_KEY"),
	})
	defer client.Close()

	ctx := context.Background()
	access, err := client.Check(ctx, attos.BalancesCheckReq{
		CustomerID: "cust_123",
		FeatureID:  "api_calls",
		Required:   "1",
	}, nil)
	if err == nil && access.Allowed {
		_, _ = client.Track(ctx, attos.BalancesTrackReq{
			CustomerID: "cust_123",
			FeatureID:  "api_calls",
			Value:      "1",
		}, nil)
	}
}
```

## Outcome Holds, Credit Lines, Routing, Contracts & Settlement Rails

- **Atomic reservations & outcomes:** `WithReservation`, `RunOutcome` (see [docs.attos.sh/sdks/go](https://docs.attos.sh/sdks/go/)).
- **Credit lines, invoicing & receivables:** `PreviewChangePlan`, `SettleInvoice`, `GetTrustTiers`, `SetTrustTiers`, `Receivables`.
- **Multi-rail settlement, routing & ERP exports:** `ListSettlementProviders`, `ConnectSettlementProvider`, `DisconnectSettlementProvider`, `SetSettlementSettings`, `SetCustomerBillingProfile`, `GetRoutingPolicy`, `SetRoutingPolicy`, `SimulateRouting`, `RoutingSavings`, `ExportErpJournal`.
- **Enterprise contracts:** `CreateCommit`, `CancelCommit`, `ListCommits`, `SetCustomerRateCard`, `GetCustomerRateCard`.
