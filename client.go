package attos

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
)

type CacheOptions struct {
	Enabled             *bool
	MaxCustomers        *int
	MaxMinSeqEntries    *int
	EagerConnect        bool
	FallbackConsistency ReadConsistency
	ReconnectBaseMs     int
	ReconnectMaxMs      int
	OnError             func(error)
}

type ClientOptions struct {
	BaseURL         string
	APIKey          string
	HTTPClient      *http.Client
	NowMs           func() int64
	WebSocketDialer WebSocketDialer
	WSRPC           *bool
	Cache           *CacheOptions
}

type Client struct {
	http                *HTTPTransport
	nowMs               func() int64
	cacheEnabled        bool
	wsRPCEnabled        bool
	fallbackConsistency ReadConsistency
	Cache               *CustomerStreamCache
	stream              *StreamConnection
}

func hasIdempotencyKey(opts *RequestOptions) bool {
	return opts != nil && opts.IdempotencyKey != nil && strings.TrimSpace(*opts.IdempotencyKey) != ""
}

func isWSInFlightLimit(raw []byte) bool {
	if len(raw) == 0 {
		return false
	}
	var env struct {
		Error string `json:"error"`
	}
	return json.Unmarshal(raw, &env) == nil && env.Error == "ws_in_flight_limit"
}

func NewClient(opts ClientOptions) *Client {
	cacheOpts := opts.Cache
	hasKey := opts.APIKey != ""
	cacheEnabled := hasKey
	if cacheOpts != nil && cacheOpts.Enabled != nil {
		cacheEnabled = *cacheOpts.Enabled
	}
	wsRPCEnabled := cacheEnabled && hasKey
	if opts.WSRPC != nil {
		wsRPCEnabled = *opts.WSRPC && hasKey
	}
	fallback := ReadConsistency("eventual")
	if cacheOpts != nil && cacheOpts.FallbackConsistency != "" {
		fallback = cacheOpts.FallbackConsistency
	}
	nowFn := opts.NowMs
	if nowFn == nil {
		nowFn = func() int64 { return time.Now().UnixMilli() }
	}

	var streamCacheOpts *StreamCacheOptions
	if cacheOpts != nil {
		streamCacheOpts = &StreamCacheOptions{
			MaxCustomers:     cacheOpts.MaxCustomers,
			MaxMinSeqEntries: cacheOpts.MaxMinSeqEntries,
		}
	}
	cache := NewCustomerStreamCache(streamCacheOpts)
	httpTransport := NewHTTPTransport(opts.BaseURL, opts.APIKey, opts.HTTPClient)

	var stream *StreamConnection
	if (cacheEnabled || wsRPCEnabled) && opts.APIKey != "" {
		var baseMs, maxMs int
		var onErr func(error)
		if cacheOpts != nil {
			baseMs = cacheOpts.ReconnectBaseMs
			maxMs = cacheOpts.ReconnectMaxMs
			onErr = cacheOpts.OnError
		}
		stream = NewStreamConnection(StreamConnectionOptions{
			BaseURL:         opts.BaseURL,
			APIKey:          opts.APIKey,
			Cache:           cache,
			Dialer:          opts.WebSocketDialer,
			ReconnectBaseMs: baseMs,
			ReconnectMaxMs:  maxMs,
			RequestTimeout:  httpTransport.Timeout(),
			OnError:         onErr,
		})
		if cacheOpts != nil && cacheOpts.EagerConnect {
			stream.EnsureConnected()
		}
	}

	return &Client{
		http:                httpTransport,
		nowMs:               nowFn,
		cacheEnabled:        cacheEnabled,
		wsRPCEnabled:        wsRPCEnabled,
		fallbackConsistency: fallback,
		Cache:               cache,
		stream:              stream,
	}
}

func (c *Client) Healthz(ctx context.Context) (HealthzResponse, error) {
	var out HealthzResponse
	empty := ""
	err := c.http.Get(ctx, "/healthz", &out, &RequestOptions{APIKey: &empty})
	return out, err
}

func (c *Client) ProvisionSandbox(ctx context.Context, req *AgentProvisionReq) (AgentProvisionResponse, error) {
	var out AgentProvisionResponse
	var body any = struct{}{}
	if req != nil {
		body = req
	}
	empty := ""
	err := c.http.Post(ctx, "/v1/agent.provision", body, &out, &RequestOptions{APIKey: &empty})
	return out, err
}

func (c *Client) StartAgentClaim(ctx context.Context, req AgentStartClaimReq) (AgentStartClaimResponse, error) {
	var out AgentStartClaimResponse
	empty := ""
	err := c.http.Post(ctx, "/v1/agent.start_claim", req, &out, &RequestOptions{APIKey: &empty})
	return out, err
}

func (c *Client) CompleteAgentClaim(ctx context.Context, req AgentCompleteClaimReq) (AgentCompleteClaimResponse, error) {
	var out AgentCompleteClaimResponse
	empty := ""
	err := c.http.Post(ctx, "/v1/agent.complete_claim", req, &out, &RequestOptions{APIKey: &empty})
	return out, err
}

func (c *Client) UpsertOrg(ctx context.Context, req OrgsUpsertReq, adminToken string) (OrgsUpsertResponse, error) {
	var out OrgsUpsertResponse
	err := c.http.Post(ctx, "/v1/orgs.upsert", req, &out, &RequestOptions{APIKey: &adminToken})
	return out, err
}

func (c *Client) UpsertModelPricing(ctx context.Context, req ModelsPricingUpsertReq, adminToken string) (ModelsPricingUpsertResponse, error) {
	var out ModelsPricingUpsertResponse
	err := c.http.Post(ctx, "/v1/models.pricing.upsert", req, &out, &RequestOptions{APIKey: &adminToken})
	return out, err
}

func (c *Client) CreateFeature(ctx context.Context, req FeaturesCreateReq) (FeaturesCreateResponse, error) {
	var out FeaturesCreateResponse
	err := c.postRPC(ctx, "/v1/features.create", req, &out, nil, false)
	return out, err
}

func (c *Client) CreatePlan(ctx context.Context, req PlansCreateReq) (PlansCreateResponse, error) {
	var out PlansCreateResponse
	err := c.postRPC(ctx, "/v1/plans.create", req, &out, nil, false)
	return out, err
}

func (c *Client) GetOrCreateCustomer(ctx context.Context, req CustomerGetOrCreateReq) (CustomerGetOrCreateResponse, error) {
	return postMutation[CustomerGetOrCreateReq, CustomerGetOrCreateResponse](
		ctx, c, "/v1/customers.get_or_create", req, req.ID, func(r CustomerGetOrCreateResponse) uint64 { return r.EventSeq }, nil, false,
	)
}

func (c *Client) GetCustomer(ctx context.Context, req CustomerGetReq) (CustomerGetResponse, error) {
	if c.cacheEnabled {
		c.Watch([]string{req.ID}, req.MinSeq)
	}
	payload := req
	payload.Consistency, payload.MinSeq = c.applyReadConsistency(req.ID, req.Consistency, req.MinSeq, req.MaxWaitMs)
	var out CustomerGetResponse
	err := c.postRPC(ctx, "/v1/customers.get", payload, &out, nil, true)
	return out, err
}

func (c *Client) SetBillingControls(ctx context.Context, req BillingControlsSetReq) (BillingControlsSetResponse, error) {
	return postMutation[BillingControlsSetReq, BillingControlsSetResponse](
		ctx, c, "/v1/customers.billing_controls.set", req, req.CustomerID, func(r BillingControlsSetResponse) uint64 { return r.EventSeq }, nil, false,
	)
}

func (c *Client) CreateEntity(ctx context.Context, req EntitiesCreateReq) (EntitiesCreateResponse, error) {
	return postMutation[EntitiesCreateReq, EntitiesCreateResponse](
		ctx, c, "/v1/entities.create", req, req.CustomerID, func(r EntitiesCreateResponse) uint64 { return r.EventSeq }, nil, false,
	)
}

func (c *Client) DeleteEntity(ctx context.Context, req EntitiesKeyReq) (EntitiesDeleteResponse, error) {
	return postMutation[EntitiesKeyReq, EntitiesDeleteResponse](
		ctx, c, "/v1/entities.delete", req, req.CustomerID, func(r EntitiesDeleteResponse) uint64 { return r.EventSeq }, nil, false,
	)
}

func (c *Client) GetEntity(ctx context.Context, req EntityGetReq) (EntityGetResponse, error) {
	payload := req
	payload.Consistency, payload.MinSeq = c.applyReadConsistency(req.CustomerID, req.Consistency, req.MinSeq, req.MaxWaitMs)
	var out EntityGetResponse
	err := c.postRPC(ctx, "/v1/entities.get", payload, &out, nil, true)
	return out, err
}

func (c *Client) Check(ctx context.Context, req BalancesCheckReq, opts *RequestOptions) (BalancesCheckResponse, error) {
	if c.cacheEnabled {
		if hit := c.Cache.EvaluateLocalCheck(req, opts, c.nowMs()); hit != nil {
			return *hit, nil
		}
		c.Watch([]string{req.CustomerID}, req.MinSeq)
	}

	sendEvent := req.SendEvent != nil && *req.SendEvent
	payload := req
	if !sendEvent {
		payload.Consistency, payload.MinSeq = c.applyReadConsistency(req.CustomerID, req.Consistency, req.MinSeq, req.MaxWaitMs)
	}
	retryOnDisconnect := !sendEvent || hasIdempotencyKey(opts)
	var out BalancesCheckResponse
	err := c.postRPC(ctx, "/v1/balances.check", payload, &out, opts, retryOnDisconnect)
	if err == nil && sendEvent && out.EventSeq > 0 {
		c.Cache.NoteMutationSeq(req.CustomerID, out.EventSeq)
	}
	return out, err
}

func committedTrackSeq(r BalancesTrackResponse) uint64 {
	if r.EventSeq > 0 && (r.LeasePending == nil || !*r.LeasePending) {
		return r.EventSeq
	}
	return 0
}

func (c *Client) Track(ctx context.Context, req BalancesTrackReq, opts *RequestOptions) (BalancesTrackResponse, error) {
	return postMutation[BalancesTrackReq, BalancesTrackResponse](
		ctx, c, "/v1/balances.track", req, req.CustomerID, committedTrackSeq, opts, true,
	)
}

func (c *Client) TrackTokens(ctx context.Context, req BalancesTrackTokensReq, opts *RequestOptions) (BalancesTrackResponse, error) {
	return postMutation[BalancesTrackTokensReq, BalancesTrackResponse](
		ctx, c, "/v1/balances.track_tokens", req, req.CustomerID, committedTrackSeq, opts, true,
	)
}

func (c *Client) Reserve(ctx context.Context, req BalancesReserveReq, opts *RequestOptions) (BalancesReserveResponse, error) {
	return postMutation[BalancesReserveReq, BalancesReserveResponse](
		ctx, c, "/v1/balances.reserve", req, req.CustomerID, func(r BalancesReserveResponse) uint64 { return r.EventSeq }, opts, true,
	)
}

func (c *Client) Finalize(ctx context.Context, req BalancesFinalizeReq, opts *RequestOptions) (BalancesFinalizeResponse, error) {
	return postMutation[BalancesFinalizeReq, BalancesFinalizeResponse](
		ctx, c, "/v1/balances.finalize", req, req.CustomerID, func(r BalancesFinalizeResponse) uint64 { return r.EventSeq }, opts, true,
	)
}

func (c *Client) CreateBalance(ctx context.Context, req BalancesCreateReq, opts *RequestOptions) (BalancesCreateResponse, error) {
	return postMutation[BalancesCreateReq, BalancesCreateResponse](
		ctx, c, "/v1/balances.create", req, req.CustomerID, func(r BalancesCreateResponse) uint64 { return r.EventSeq }, opts, true,
	)
}

func (c *Client) AttachBilling(ctx context.Context, req BillingAttachReq, opts *RequestOptions) (BillingAttachResponse, error) {
	return postMutation[BillingAttachReq, BillingAttachResponse](
		ctx, c, "/v1/billing.attach", req, req.CustomerID, func(r BillingAttachResponse) uint64 { return r.EventSeq }, opts, true,
	)
}

func (c *Client) PreviewAttach(ctx context.Context, req BillingAttachReq) (BillingPreviewAttachResponse, error) {
	var out BillingPreviewAttachResponse
	err := c.postRPC(ctx, "/v1/billing.preview_attach", req, &out, nil, true)
	return out, err
}

func (c *Client) QueryUsage(ctx context.Context, req UsageQueryReq) (UsageQueryResponse, error) {
	var out UsageQueryResponse
	err := c.postRPC(ctx, "/v1/usage.query", req, &out, nil, true)
	return out, err
}

func (c *Client) ListLedger(ctx context.Context, req LedgerListReq) (LedgerListResponse, error) {
	var out LedgerListResponse
	err := c.postRPC(ctx, "/v1/ledger.list", req, &out, nil, true)
	return out, err
}

func (c *Client) UpsertAnalyticsRates(ctx context.Context, req AnalyticsRatesUpsertReq) (AnalyticsRatesUpsertResponse, error) {
	var out AnalyticsRatesUpsertResponse
	err := c.postRPC(ctx, "/v1/analytics.rates.upsert", req, &out, nil, true)
	return out, err
}

func (c *Client) ListAnalyticsRates(ctx context.Context, req AnalyticsRatesListReq) (AnalyticsRatesListResponse, error) {
	var out AnalyticsRatesListResponse
	err := c.postRPC(ctx, "/v1/analytics.rates.list", req, &out, nil, true)
	return out, err
}

func (c *Client) QueryMargin(ctx context.Context, req AnalyticsMarginReq) (AnalyticsMarginResponse, error) {
	var out AnalyticsMarginResponse
	err := c.postRPC(ctx, "/v1/analytics.margin", req, &out, nil, true)
	return out, err
}

func (c *Client) QueryRunway(ctx context.Context, req AnalyticsRunwayReq) (AnalyticsRunwayResponse, error) {
	var out AnalyticsRunwayResponse
	err := c.postRPC(ctx, "/v1/analytics.runway", req, &out, nil, true)
	return out, err
}

func (c *Client) RunBacktest(ctx context.Context, req AnalyticsBacktestReq) (AnalyticsBacktestResponse, error) {
	var out AnalyticsBacktestResponse
	err := c.postRPC(ctx, "/v1/analytics.backtest", req, &out, nil, true)
	return out, err
}

func (c *Client) PreviewChangePlan(ctx context.Context, req BillingPreviewChangePlanReq) (BillingPreviewChangePlanResponse, error) {
	var out BillingPreviewChangePlanResponse
	err := c.postRPC(ctx, "/v1/billing.preview_change_plan", req, &out, nil, true)
	return out, err
}

func (c *Client) CreateCheckoutSession(ctx context.Context, req BillingCheckoutSessionReq, opts *RequestOptions) (BillingCheckoutSessionResponse, error) {
	var out BillingCheckoutSessionResponse
	err := c.postRPC(ctx, "/v1/billing.checkout_session", req, &out, opts, false)
	return out, err
}

func (c *Client) CreatePortalSession(ctx context.Context, req BillingPortalSessionReq, opts *RequestOptions) (BillingPortalSessionResponse, error) {
	var out BillingPortalSessionResponse
	err := c.postRPC(ctx, "/v1/billing.portal_session", req, &out, opts, false)
	return out, err
}

func (c *Client) SettleInvoice(ctx context.Context, req InvoicesSettleReq, opts *RequestOptions) (InvoicesSettleResponse, error) {
	return postMutation[InvoicesSettleReq, InvoicesSettleResponse](
		ctx, c, "/v1/invoices.settle", req, req.CustomerID, func(r InvoicesSettleResponse) uint64 { return r.EventSeq }, opts, true,
	)
}

func (c *Client) GetTrustTiers(ctx context.Context) (BillingTrustTiersResponse, error) {
	var out BillingTrustTiersResponse
	err := c.postRPC(ctx, "/v1/billing.trust_tiers.get", struct{}{}, &out, nil, true)
	return out, err
}

func (c *Client) SetTrustTiers(ctx context.Context, req BillingTrustTiersSetReq) (BillingTrustTiersResponse, error) {
	var out BillingTrustTiersResponse
	err := c.postRPC(ctx, "/v1/billing.trust_tiers.set", req, &out, nil, true)
	return out, err
}

func (c *Client) Receivables(ctx context.Context, req AnalyticsReceivablesReq) (AnalyticsReceivablesResponse, error) {
	var out AnalyticsReceivablesResponse
	err := c.postRPC(ctx, "/v1/analytics.receivables", req, &out, nil, true)
	return out, err
}

func (c *Client) ListSettlementProviders(ctx context.Context) (OrgSettlementListResponse, error) {
	var out OrgSettlementListResponse
	err := c.postRPC(ctx, "/v1/org.settlement.list", struct{}{}, &out, nil, true)
	return out, err
}

func (c *Client) ConnectSettlementProvider(ctx context.Context, req OrgSettlementConnectRequest) (OrgSettlementConnectResponse, error) {
	var out OrgSettlementConnectResponse
	err := c.postRPC(ctx, "/v1/org.settlement.connect", req, &out, nil, true)
	return out, err
}

func (c *Client) DisconnectSettlementProvider(ctx context.Context, req OrgSettlementDisconnectRequest) (OrgSettlementDisconnectResponse, error) {
	var out OrgSettlementDisconnectResponse
	err := c.postRPC(ctx, "/v1/org.settlement.disconnect", req, &out, nil, true)
	return out, err
}

func (c *Client) SetSettlementSettings(ctx context.Context, req OrgSettlementSettingsSetRequest) (OrgSettlementSettingsResponse, error) {
	var out OrgSettlementSettingsResponse
	err := c.postRPC(ctx, "/v1/org.settlement.settings.set", req, &out, nil, true)
	return out, err
}

func (c *Client) SetCustomerBillingProfile(ctx context.Context, req CustomerBillingProfileSetRequest) (CustomerBillingProfileResponse, error) {
	var out CustomerBillingProfileResponse
	err := c.postRPC(ctx, "/v1/customers.billing_profile.set", req, &out, nil, true)
	return out, err
}

func (c *Client) ExportErpJournal(ctx context.Context, req AnalyticsErpJournalRequest) (AnalyticsErpJournalResponse, error) {
	var out AnalyticsErpJournalResponse
	err := c.postRPC(ctx, "/v1/analytics.erp_journal", req, &out, nil, true)
	return out, err
}

func (c *Client) GetRoutingPolicy(ctx context.Context) (OrgRoutingGetResponse, error) {
	var out OrgRoutingGetResponse
	err := c.postRPC(ctx, "/v1/org.routing.get", struct{}{}, &out, nil, true)
	return out, err
}

func (c *Client) SetRoutingPolicy(ctx context.Context, req OrgRoutingSetRequest) (OrgRoutingSetResponse, error) {
	var out OrgRoutingSetResponse
	err := c.postRPC(ctx, "/v1/org.routing.set", req, &out, nil, true)
	return out, err
}

func (c *Client) SimulateRouting(ctx context.Context, req OrgRoutingSimulateRequest) (OrgRoutingSimulateResponse, error) {
	var out OrgRoutingSimulateResponse
	err := c.postRPC(ctx, "/v1/org.routing.simulate", req, &out, nil, true)
	return out, err
}

func (c *Client) RoutingSavings(ctx context.Context, req AnalyticsRoutingSavingsRequest) (AnalyticsRoutingSavingsResponse, error) {
	var out AnalyticsRoutingSavingsResponse
	err := c.postRPC(ctx, "/v1/analytics.routing_savings", req, &out, nil, true)
	return out, err
}

func (c *Client) CreateCommit(ctx context.Context, req ContractsCommitCreateReq, opts *RequestOptions) (ContractsCommitCreateResponse, error) {
	return postMutation[ContractsCommitCreateReq, ContractsCommitCreateResponse](
		ctx, c, "/v1/contracts.commits.create", req, req.CustomerID, func(r ContractsCommitCreateResponse) uint64 { return r.EventSeq }, opts, true,
	)
}

func (c *Client) CancelCommit(ctx context.Context, req ContractsCommitCancelReq, opts *RequestOptions) (ContractsCommitCancelResponse, error) {
	return postMutation[ContractsCommitCancelReq, ContractsCommitCancelResponse](
		ctx, c, "/v1/contracts.commits.cancel", req, req.CustomerID, func(r ContractsCommitCancelResponse) uint64 { return r.EventSeq }, opts, true,
	)
}

func (c *Client) ListCommits(ctx context.Context, req ContractsCommitListReq) (ContractsCommitListResponse, error) {
	var out ContractsCommitListResponse
	err := c.postRPC(ctx, "/v1/contracts.commits.list", req, &out, nil, true)
	return out, err
}

func (c *Client) SetCustomerRateCard(ctx context.Context, req CustomerRateCardSetReq) (CustomerRateCardSetResponse, error) {
	return postMutation[CustomerRateCardSetReq, CustomerRateCardSetResponse](
		ctx, c, "/v1/customers.rate_card.set", req, req.CustomerID, func(r CustomerRateCardSetResponse) uint64 { return r.EventSeq }, nil, false,
	)
}

func (c *Client) GetCustomerRateCard(ctx context.Context, req CustomerRateCardGetReq) (CustomerRateCardGetResponse, error) {
	var out CustomerRateCardGetResponse
	err := c.postRPC(ctx, "/v1/customers.rate_card.get", req, &out, nil, true)
	return out, err
}

func (c *Client) CreateCustomerSessionToken(ctx context.Context, req CustomersSessionTokenReq) (CustomersSessionTokenResponse, error) {
	var out CustomersSessionTokenResponse
	err := c.postRPC(ctx, "/v1/customers.session_token", req, &out, nil, false)
	return out, err
}

func (c *Client) ListWebhooks(ctx context.Context) (OrgWebhooksListResponse, error) {
	var out OrgWebhooksListResponse
	err := c.postRPC(ctx, "/v1/org.webhooks.list", struct{}{}, &out, nil, true)
	return out, err
}

func (c *Client) CreateWebhook(ctx context.Context, req OrgWebhookCreateReq) (OrgWebhookCreateResponse, error) {
	var out OrgWebhookCreateResponse
	err := c.postRPC(ctx, "/v1/org.webhooks.create", req, &out, nil, false)
	return out, err
}

func (c *Client) DeleteWebhook(ctx context.Context, req OrgWebhookDeleteReq) (OrgWebhookDeleteResponse, error) {
	var out OrgWebhookDeleteResponse
	err := c.postRPC(ctx, "/v1/org.webhooks.delete", req, &out, nil, true)
	return out, err
}

func (c *Client) ListWebhookDeliveries(ctx context.Context, req OrgWebhookDeliveriesReq) (OrgWebhookDeliveriesResponse, error) {
	var out OrgWebhookDeliveriesResponse
	err := c.postRPC(ctx, "/v1/org.webhooks.deliveries", req, &out, nil, true)
	return out, err
}

func (c *Client) CreateAdjustment(ctx context.Context, req BillingAdjustmentCreateReq, opts *RequestOptions) (BillingAdjustmentResponse, error) {
	return postMutation[BillingAdjustmentCreateReq, BillingAdjustmentResponse](
		ctx, c, "/v1/billing.adjustments.create", req, req.CustomerID, func(r BillingAdjustmentResponse) uint64 { return r.EventSeq }, opts, true,
	)
}

func (c *Client) ListAdjustments(ctx context.Context, req BillingAdjustmentListReq) (BillingAdjustmentListResponse, error) {
	var out BillingAdjustmentListResponse
	err := c.postRPC(ctx, "/v1/billing.adjustments.list", req, &out, nil, true)
	return out, err
}

func (c *Client) GetCachedCustomer(customerID string, explicitMinSeq *uint64) *StreamCustomerSnapshot {
	return c.Cache.GetCachedCustomer(customerID, c.nowMs(), explicitMinSeq)
}

func (c *Client) Watch(customerIDs []string, minSeq *uint64) {
	added, evicted := c.Cache.Watch(customerIDs)
	if c.stream == nil {
		return
	}
	c.stream.EnsureConnected()
	if len(evicted) > 0 {
		c.stream.SendUnsubscribe(evicted)
	}
	if len(added) > 0 {
		c.stream.SendSubscribe(added, minSeq)
	}
}

func (c *Client) Unwatch(customerIDs []string) {
	removed := c.Cache.Unwatch(customerIDs)
	if len(removed) > 0 && c.stream != nil {
		c.stream.SendUnsubscribe(removed)
	}
}

func (c *Client) Close() {
	if c.stream != nil {
		c.stream.Close()
	}
}

func (c *Client) postRPC(
	ctx context.Context,
	path string,
	reqBody any,
	respOut any,
	opts *RequestOptions,
	retryOnDisconnect bool,
) error {
	if !c.wsRPCEnabled || c.stream == nil || (opts != nil && opts.APIKey != nil) {
		return c.http.Post(ctx, path, reqBody, respOut, opts)
	}
	c.stream.EnsureConnected()
	var idem *string
	if opts != nil {
		idem = opts.IdempotencyKey
	}
	status, rawBody, sent, err := c.stream.SendRequest(ctx, path, reqBody, idem)
	if !sent && err == nil {
		return c.http.Post(ctx, path, reqBody, respOut, opts)
	}
	if err != nil {
		if sent && errors.Is(err, ErrWSDisconnected) && retryOnDisconnect {
			return c.http.Post(ctx, path, reqBody, respOut, opts)
		}
		return err
	}
	if status == 429 && isWSInFlightLimit(rawBody) {
		return c.http.Post(ctx, path, reqBody, respOut, opts)
	}
	return decodeGatewayResponse(status, rawBody, respOut)
}

func postMutation[Req any, Resp any](
	ctx context.Context,
	c *Client,
	path string,
	req Req,
	customerID string,
	seqOf func(Resp) uint64,
	opts *RequestOptions,
	supportsIdempotency bool,
) (Resp, error) {
	var out Resp
	retryOnDisconnect := supportsIdempotency && hasIdempotencyKey(opts)
	if err := c.postRPC(ctx, path, req, &out, opts, retryOnDisconnect); err != nil {
		return out, err
	}
	if seq := seqOf(out); seq > 0 {
		c.Cache.NoteMutationSeq(customerID, seq)
	}
	return out, nil
}

func (c *Client) applyReadConsistency(
	customerID string,
	consistency *ReadConsistency,
	explicitMinSeq *uint64,
	maxWaitMs *uint64,
) (*ReadConsistency, *uint64) {
	if consistency != nil && *consistency == "strong" {
		return consistency, explicitMinSeq
	}
	minSeq := c.Cache.RequiredMinSeq(customerID, explicitMinSeq)
	if minSeq == 0 {
		return consistency, explicitMinSeq
	}
	callerEventual := (consistency != nil && *consistency == "eventual") ||
		explicitMinSeq != nil ||
		maxWaitMs != nil
	if !callerEventual && c.fallbackConsistency != "eventual" {
		return consistency, explicitMinSeq
	}
	effCons := ReadConsistency("eventual")
	if consistency != nil {
		effCons = *consistency
	}
	return &effCons, &minSeq
}
