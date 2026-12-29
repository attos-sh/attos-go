package attos

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// RequestOptions configures per-call auth or idempotency overrides.
type RequestOptions struct {
	APIKey         *string
	IdempotencyKey *string
}

// APIError represents a non-2xx JSON or HTTP error returned by the Attos API.
type APIError struct {
	Status     int
	Code       string
	Message    string
	ReasonCode *int64
	DetailCode *int64
	Body       any
}

func (e *APIError) Error() string {
	return e.Message
}

// HTTPTransport wraps *http.Client with bearer auth, idempotency, and error decoding.
type HTTPTransport struct {
	BaseURL       string
	defaultAPIKey string
	client        *http.Client
}

func NewHTTPTransport(baseURL, apiKey string, client *http.Client) *HTTPTransport {
	c := client
	if c == nil {
		c = &http.Client{Timeout: 10 * time.Second}
	}
	return &HTTPTransport{
		BaseURL:       strings.TrimRight(baseURL, "/"),
		defaultAPIKey: apiKey,
		client:        c,
	}
}

func (t *HTTPTransport) Timeout() time.Duration {
	if t.client == nil {
		return 10 * time.Second
	}
	return t.client.Timeout
}

func decodeGatewayResponse(statusCode int, rawBytes []byte, respOut any) error {
	if statusCode >= 200 && statusCode < 300 {
		if respOut != nil && len(rawBytes) > 0 {
			return json.Unmarshal(rawBytes, respOut)
		}
		return nil
	}

	rawText := string(rawBytes)
	var parsed any
	if len(rawBytes) > 0 {
		if err := json.Unmarshal(rawBytes, &parsed); err != nil {
			parsed = map[string]any{"raw": rawText}
		}
	}

	obj, _ := parsed.(map[string]any)
	if obj != nil {
		if errStr, _ := obj["error"].(string); errStr == "command_rejected" {
			if reasonF, ok := obj["reason_code"].(float64); ok {
				reasonCode := int64(reasonF)
				var detailCode int64
				if detailF, ok := obj["detail_code"].(float64); ok {
					detailCode = int64(detailF)
				}
				return &APIError{
					Status:     statusCode,
					Code:       "command_rejected",
					Message:    fmt.Sprintf("command_rejected (reason_code=%d, detail_code=%d)", reasonCode, detailCode),
					ReasonCode: &reasonCode,
					DetailCode: &detailCode,
					Body:       parsed,
				}
			}
		}
	}
	code := fmt.Sprintf("http_%d", statusCode)
	if obj != nil {
		if c, ok := obj["error"].(string); ok {
			code = c
		}
	}
	msg := fmt.Sprintf("HTTP %d", statusCode)
	if obj != nil {
		if m, ok := obj["message"].(string); ok {
			msg = m
		} else if raw, ok := obj["raw"].(string); ok && raw != "" {
			msg = raw
		}
	}
	return &APIError{
		Status:  statusCode,
		Code:    code,
		Message: msg,
		Body:    parsed,
	}
}

func (t *HTTPTransport) Get(ctx context.Context, path string, respOut any, opts *RequestOptions) error {
	return t.request(ctx, http.MethodGet, path, nil, respOut, opts)
}

func (t *HTTPTransport) Post(ctx context.Context, path string, reqBody any, respOut any, opts *RequestOptions) error {
	return t.request(ctx, http.MethodPost, path, reqBody, respOut, opts)
}

func (t *HTTPTransport) request(
	ctx context.Context,
	method string,
	path string,
	reqBody any,
	respOut any,
	opts *RequestOptions,
) error {
	var bodyReader io.Reader
	hasJSONBody := false
	if method == http.MethodPost && reqBody != nil {
		encoded, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		bodyReader = bytes.NewReader(encoded)
		hasJSONBody = true
	}

	req, err := http.NewRequestWithContext(ctx, method, t.BaseURL+path, bodyReader)
	if err != nil {
		return err
	}

	bearer := t.defaultAPIKey
	if opts != nil && opts.APIKey != nil {
		bearer = *opts.APIKey
	}
	if bearer != "" {
		req.Header.Set("authorization", "Bearer "+bearer)
	}
	if opts != nil && opts.IdempotencyKey != nil {
		req.Header.Set("idempotency-key", *opts.IdempotencyKey)
	}
	if hasJSONBody {
		req.Header.Set("content-type", "application/json")
	}

	resp, err := t.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	rawBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}

	return decodeGatewayResponse(resp.StatusCode, rawBytes, respOut)
}
