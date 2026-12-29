package attos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

const (
	MaxWSFrameBytes        = 256 * 1024
	DefaultMaxInFlightRPCs = 64
)

var ErrWSDisconnected = errors.New("websocket stream closed while request was in flight")

type wsRPCResult struct {
	status       int
	body         json.RawMessage
	disconnected bool
}

// WebSocketConn abstracts a text-frame WebSocket connection for StreamConnection.
type WebSocketConn interface {
	ReadText() (string, error)
	WriteText(data string) error
	Close() error
}

// WebSocketDialer opens an authenticated WebSocketConn for /v1/stream.
type WebSocketDialer func(ctx context.Context, url string, headers http.Header) (WebSocketConn, error)

type gorillaWSConn struct {
	conn *websocket.Conn
}

func (g *gorillaWSConn) ReadText() (string, error) {
	for {
		mt, data, err := g.conn.ReadMessage()
		if err != nil {
			return "", err
		}
		if mt == websocket.TextMessage {
			return string(data), nil
		}
	}
}

func (g *gorillaWSConn) WriteText(data string) error {
	return g.conn.WriteMessage(websocket.TextMessage, []byte(data))
}

func (g *gorillaWSConn) Close() error {
	return g.conn.Close()
}

func defaultWebSocketDialer(ctx context.Context, url string, headers http.Header) (WebSocketConn, error) {
	conn, resp, err := websocket.DefaultDialer.DialContext(ctx, url, headers)
	if resp != nil && resp.Body != nil {
		resp.Body.Close()
	}
	if err != nil {
		return nil, err
	}
	return &gorillaWSConn{conn: conn}, nil
}

type StreamConnectionOptions struct {
	BaseURL         string
	APIKey          string
	Cache           *CustomerStreamCache
	Dialer          WebSocketDialer
	ReconnectBaseMs int
	ReconnectMaxMs  int
	RequestTimeout  time.Duration
	JitterFn        func() float64
	OnError         func(error)
}

type StreamConnection struct {
	wsBaseURL       string
	apiKey          string
	cache           *CustomerStreamCache
	dialer          WebSocketDialer
	reconnectBaseMs int
	reconnectMaxMs  int
	requestTimeout  time.Duration
	jitterFn        func() float64
	onError         func(error)

	nextReqID         atomic.Uint64
	mu                sync.Mutex
	writeMu           sync.Mutex
	socket            WebSocketConn
	connecting        bool
	closed            bool
	rpcEnabled        bool
	maxInFlight       int
	pending           map[string]chan wsRPCResult
	reconnectAttempts int
	stopCh            chan struct{}
	ctx               context.Context
	cancel            context.CancelFunc
	wg                sync.WaitGroup
}

func NewStreamConnection(opts StreamConnectionOptions) *StreamConnection {
	trimmed := strings.TrimRight(opts.BaseURL, "/")
	wsBaseURL := trimmed
	if strings.HasPrefix(trimmed, "https://") {
		wsBaseURL = "wss://" + strings.TrimPrefix(trimmed, "https://")
	} else if strings.HasPrefix(trimmed, "http://") {
		wsBaseURL = "ws://" + strings.TrimPrefix(trimmed, "http://")
	}
	baseMs := opts.ReconnectBaseMs
	if baseMs <= 0 {
		baseMs = 250
	}
	maxMs := opts.ReconnectMaxMs
	if maxMs <= 0 {
		maxMs = 30_000
	}
	reqTimeout := opts.RequestTimeout
	if reqTimeout <= 0 {
		reqTimeout = 10 * time.Second
	}
	dialer := opts.Dialer
	if dialer == nil {
		dialer = defaultWebSocketDialer
	}
	jitterFn := opts.JitterFn
	if jitterFn == nil {
		jitterFn = rand.Float64
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &StreamConnection{
		wsBaseURL:       wsBaseURL,
		apiKey:          opts.APIKey,
		cache:           opts.Cache,
		dialer:          dialer,
		reconnectBaseMs: baseMs,
		reconnectMaxMs:  maxMs,
		requestTimeout:  reqTimeout,
		jitterFn:        jitterFn,
		onError:         opts.OnError,
		maxInFlight:     DefaultMaxInFlightRPCs,
		pending:         make(map[string]chan wsRPCResult),
		stopCh:          make(chan struct{}),
		ctx:             ctx,
		cancel:          cancel,
	}
}

func (s *StreamConnection) IsRPCReady() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.closed && s.socket != nil && s.rpcEnabled
}

func (s *StreamConnection) EnsureConnected() {
	s.mu.Lock()
	if s.closed || s.socket != nil || s.connecting {
		s.mu.Unlock()
		return
	}
	s.connecting = true
	s.wg.Add(1)
	s.mu.Unlock()

	go s.runLoop()
}

func (s *StreamConnection) failPendingLocked() []chan wsRPCResult {
	if len(s.pending) == 0 {
		return nil
	}
	chans := make([]chan wsRPCResult, 0, len(s.pending))
	for _, ch := range s.pending {
		chans = append(chans, ch)
	}
	clear(s.pending)
	return chans
}

func notifyPendingDisconnect(chans []chan wsRPCResult) {
	for _, ch := range chans {
		select {
		case ch <- wsRPCResult{disconnected: true}:
		default:
		}
	}
}

func (s *StreamConnection) runLoop() {
	defer s.wg.Done()
	for {
		query := s.cache.ReconnectQuery()
		url := s.wsBaseURL + "/v1/stream"
		if query != "" {
			url += "?" + query
		}
		hdr := make(http.Header)
		hdr.Set("authorization", "Bearer "+s.apiKey)

		ws, err := s.dialer(s.ctx, url, hdr)
		if err != nil {
			if s.onError != nil && s.ctx.Err() == nil {
				s.onError(err)
			}
			s.mu.Lock()
			s.connecting = false
			closed := s.closed
			delay := s.nextBackoffLocked()
			s.mu.Unlock()
			if closed {
				return
			}
			select {
			case <-s.stopCh:
				return
			case <-time.After(delay):
				s.mu.Lock()
				if s.closed {
					s.mu.Unlock()
					return
				}
				s.connecting = true
				s.mu.Unlock()
				continue
			}
		}

		s.mu.Lock()
		s.connecting = false
		if s.closed {
			s.mu.Unlock()
			_ = ws.Close()
			return
		}
		s.socket = ws
		s.rpcEnabled = false
		s.maxInFlight = DefaultMaxInFlightRPCs
		s.reconnectAttempts = 0
		s.mu.Unlock()

		s.SendSubscribe(s.cache.WatchedIDs(), nil)

		for {
			text, err := ws.ReadText()
			if err != nil {
				break
			}
			s.HandleTextFrame(ws, text)
		}

		var pendingChans []chan wsRPCResult
		s.mu.Lock()
		staleOrClosed := s.closed
		if s.socket == ws {
			s.socket = nil
			s.rpcEnabled = false
			pendingChans = s.failPendingLocked()
			s.cache.MarkDisconnected()
		}
		delay := s.nextBackoffLocked()
		s.mu.Unlock()
		notifyPendingDisconnect(pendingChans)
		_ = ws.Close()

		if staleOrClosed {
			return
		}
		select {
		case <-s.stopCh:
			return
		case <-time.After(delay):
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				return
			}
			s.connecting = true
			s.mu.Unlock()
		}
	}
}

func (s *StreamConnection) HandleTextFrame(ws WebSocketConn, data string) {
	s.mu.Lock()
	if s.socket != ws {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	var frame StreamServerFrame
	if err := json.Unmarshal([]byte(data), &frame); err != nil {
		if s.onError != nil {
			s.onError(err)
		}
		return
	}

	if frame.Type == "response" {
		if frame.Response == nil {
			return
		}
		s.mu.Lock()
		if s.socket != ws {
			s.mu.Unlock()
			return
		}
		ch, ok := s.pending[frame.Response.ID]
		delete(s.pending, frame.Response.ID)
		s.mu.Unlock()
		if ok {
			select {
			case ch <- wsRPCResult{status: int(frame.Response.Status), body: frame.Response.Body}:
			default:
			}
		}
		return
	}

	if frame.Type == "hello" && frame.Hello != nil {
		s.mu.Lock()
		if s.socket != ws {
			s.mu.Unlock()
			return
		}
		s.rpcEnabled = frame.Hello.RPCEnabled != nil && *frame.Hello.RPCEnabled
		if frame.Hello.MaxInFlightRequests != nil && *frame.Hello.MaxInFlightRequests > 0 {
			s.maxInFlight = int(*frame.Hello.MaxInFlightRequests)
		} else {
			s.maxInFlight = DefaultMaxInFlightRPCs
		}
		s.mu.Unlock()
	}

	s.cache.ApplyServerFrame(frame)
	if s.cache.IsConnected() && (frame.Type == "resync_required" || frame.Type == "catalog_changed") {
		s.SendSubscribe(s.cache.WatchedIDs(), nil)
	}
}

func (s *StreamConnection) SendRequest(
	ctx context.Context,
	path string,
	body any,
	idempotencyKey *string,
) (int, json.RawMessage, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, false, err
	}
	if !s.IsRPCReady() {
		return 0, nil, false, nil
	}

	reqID := fmt.Sprintf("r_%d", s.nextReqID.Add(1))
	bodyVal := body
	if bodyVal == nil {
		bodyVal = struct{}{}
	}
	encoded, err := json.Marshal(StreamRequestFrame{
		Type:           "request",
		ID:             reqID,
		Path:           path,
		Body:           bodyVal,
		IdempotencyKey: idempotencyKey,
	})
	if err != nil {
		return 0, nil, false, err
	}
	if len(encoded) > MaxWSFrameBytes {
		return 0, nil, false, nil
	}

	ch := make(chan wsRPCResult, 1)
	s.writeMu.Lock()
	s.mu.Lock()
	ws := s.socket
	if s.closed || ws == nil || !s.rpcEnabled || len(s.pending) >= s.maxInFlight {
		s.mu.Unlock()
		s.writeMu.Unlock()
		return 0, nil, false, nil
	}
	s.pending[reqID] = ch
	s.mu.Unlock()

	writeErr := ws.WriteText(string(encoded))
	s.writeMu.Unlock()
	if writeErr != nil {
		s.mu.Lock()
		delete(s.pending, reqID)
		s.mu.Unlock()
		return 0, nil, true, fmt.Errorf("%w: %v", ErrWSDisconnected, writeErr)
	}

	var timer *time.Timer
	var timerCh <-chan time.Time
	if s.requestTimeout > 0 {
		timer = time.NewTimer(s.requestTimeout)
		defer timer.Stop()
		timerCh = timer.C
	}

	select {
	case res := <-ch:
		if res.disconnected {
			return 0, nil, true, ErrWSDisconnected
		}
		return res.status, res.body, true, nil
	case <-ctx.Done():
		s.mu.Lock()
		delete(s.pending, reqID)
		s.mu.Unlock()
		return 0, nil, true, ctx.Err()
	case <-timerCh:
		s.mu.Lock()
		delete(s.pending, reqID)
		s.mu.Unlock()
		return 0, nil, true, fmt.Errorf("websocket rpc timed out (%s): %w", path, context.DeadlineExceeded)
	}
}

func (s *StreamConnection) SendSubscribe(customerIDs []string, minSeq *uint64) {
	s.mu.Lock()
	ws := s.socket
	s.mu.Unlock()
	if len(customerIDs) == 0 || ws == nil {
		return
	}
	for _, chunk := range s.cache.SubscribeChunks(customerIDs) {
		payload := StreamSubscribeFrame{
			Type:        "subscribe",
			CustomerIds: chunk,
			MinSeq:      minSeq,
		}
		s.sendJSON(ws, payload)
	}
}

func (s *StreamConnection) SendUnsubscribe(customerIDs []string) {
	s.mu.Lock()
	ws := s.socket
	s.mu.Unlock()
	if len(customerIDs) == 0 || ws == nil {
		return
	}
	for _, chunk := range s.cache.SubscribeChunks(customerIDs) {
		s.sendJSON(ws, StreamUnsubscribeFrame{
			Type:        "unsubscribe",
			CustomerIds: chunk,
		})
	}
}

func (s *StreamConnection) sendJSON(ws WebSocketConn, payload any) {
	encoded, err := json.Marshal(payload)
	if err != nil {
		if s.onError != nil {
			s.onError(err)
		}
		return
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.Lock()
	active := s.socket == ws
	s.mu.Unlock()
	if !active {
		return
	}
	if err := ws.WriteText(string(encoded)); err != nil && s.onError != nil {
		s.onError(err)
	}
}

func (s *StreamConnection) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.rpcEnabled = false
	close(s.stopCh)
	s.cancel()
	ws := s.socket
	s.socket = nil
	pendingChans := s.failPendingLocked()
	s.mu.Unlock()

	notifyPendingDisconnect(pendingChans)
	if ws != nil {
		_ = ws.Close()
	}
	s.cache.MarkDisconnected()
	s.wg.Wait()
}

func (s *StreamConnection) nextBackoffLocked() time.Duration {
	shift := min(s.reconnectAttempts, 16)
	exp := min(s.reconnectMaxMs, s.reconnectBaseMs<<shift)
	s.reconnectAttempts++
	jitter := int(float64(exp) * 0.2 * s.jitterFn())
	return time.Duration(min(s.reconnectMaxMs, exp+jitter)) * time.Millisecond
}
