package providers

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/yetone/alma/server-go/internal/jsonx"
)

// The fetch a chat turn's provider uses (B4): Node's networkFetch with
// streamTurn's llmRequestHints — the header timer is network.llmTimeout
// (0 = none) and there is no transport retry — plus the request log.

const (
	defaultLLMTimeoutMs = 300_000   // DEFAULT_LLM_TIMEOUT_MS
	maxLLMTimerMs       = 3_600_000 // MAX_LLM_TIMER_MS
	requestLogFile      = "network-requests.log"
	requestLogMaxBytes  = 5 * 1024 * 1024
	hintTimeoutHeader   = "X-Alma-Timeout-Ms"
	hintRetryHeader     = "X-Alma-Retry-Attempts"
	hintServiceTier     = "X-Alma-Service-Tier"
)

// normalizeLlmTimer: 0 stays 0, anything else is clamped into [10s, 1h]; NaN falls back.
func normalizeLLMTimer(n, fallback float64) float64 {
	if math.IsNaN(n) || math.IsInf(n, 0) {
		return fallback
	}
	if n <= 0 {
		return 0
	}
	return jsClamp(n, 10_000, maxLLMTimerMs)
}

// LLMFetchOptions configures LLMFetch.
type LLMFetchOptions struct {
	DB func() *sql.DB
	// DataDir holds network-requests.log ("" = console and debug stream only).
	DataDir string
	// Debug, when set, receives each request-log line for the SSE debug
	// stream (emitSSEDebug(stamped, 'api')).
	Debug func(line string)
	// ResolveSystemProxy (B10) answers network.proxy type "system": the
	// proxy URL Node's SystemProxyDispatcher uses for target, or "" for
	// direct (nodebridge.Client.ResolveProxy). Nil, or an error, is direct,
	// as Node goes direct when Chromium's lookup fails.
	ResolveSystemProxy func(ctx context.Context, target string) (string, error)
}

// systemProxy is SystemProxyDispatcher's choice for req: the proxy Node
// resolved for its origin, or a disabled proxy (direct, keeping the IPv4 pin
// and the custom CA like Node's `direct` agent).
func (o LLMFetchOptions) systemProxy(req *http.Request) proxySettings {
	if o.ResolveSystemProxy == nil {
		return proxySettings{}
	}
	uri, err := o.ResolveSystemProxy(req.Context(), req.URL.Scheme+"://"+req.URL.Host)
	if err != nil || uri == "" {
		return proxySettings{}
	}
	if p, ok := proxySettingsFromURI(uri); ok {
		return p
	}
	return proxySettings{}
}

// proxySettingsFromURI is network.ts proxySettingsFromUri.
func proxySettingsFromURI(uri string) (proxySettings, bool) {
	u, err := url.Parse(uri)
	if err != nil || u.Hostname() == "" {
		return proxySettings{}, false
	}
	p := proxySettings{Enabled: true, Type: "http", Host: u.Hostname()}
	switch u.Scheme {
	case "socks5":
		p.Type = "socks5"
	case "https":
		p.Type = "https"
	}
	if n, err := strconv.Atoi(u.Port()); err == nil && n > 0 {
		p.Port = n
	} else if p.Type == "https" {
		p.Port = 443
	} else {
		p.Port = 80
	}
	if u.User != nil {
		p.Username = u.User.Username()
		p.Password, _ = u.User.Password()
	}
	return p, true
}

// ErrInvalidURL is the TypeError `new URL()` throws for a string it cannot
// parse (ERR_INVALID_URL). The AI SDK hands it on as it is (not "fetch
// failed"). Node throws it for a manual http(s) proxy whose port is not an
// integer (errInvalidProxyURL) and for a custom openai-chat provider with no
// baseURL (createOpenAICompatible's url(): internal/turns).
var ErrInvalidURL error = nodeTypeError{msg: "Invalid URL", code: "ERR_INVALID_URL"}

// errInvalidProxyURL is the TypeError Node's networkFetch throws for a manual
// http(s) proxy whose port is not an integer (8080.5 survives
// normalizeProxySettings): undici's ProxyAgent cannot parse
// http://host:8080.5, so getDispatcher fails before any request is made.
var errInvalidProxyURL = ErrInvalidURL

// nodeTypeError is a Node TypeError, with a system error code or none.
type nodeTypeError struct{ msg, code string }

// NodeTypeError is a TypeError with message msg and code ("" for none), as
// a turn error: name "TypeError", details.code from code.
func NodeTypeError(msg, code string) error { return nodeTypeError{msg: msg, code: code} }

func (e nodeTypeError) Error() string { return e.msg }
func (e nodeTypeError) Name() string  { return "TypeError" }
func (e nodeTypeError) Code() string  { return e.code }

// invalidProxyURL: getProxyDispatcher reaches createHttpProxyDispatcher
// (enabled, a host, a port) with a port no URL accepts. A socks5 proxy takes
// the port as a number and fails differently (it stays in Node: b5:proxy-port).
func invalidProxyURL(p proxySettings) bool {
	return p.Enabled && p.Host != "" && p.Port < 0 && (p.Type == "http" || p.Type == "https")
}

// LLMFetch is networkFetch(url, { headers: llmRequestHints() }) as a fetch
// for the AI SDK port.
func LLMFetch(o LLMFetchOptions) func(*http.Request) (*http.Response, error) {
	return WithMultiKeyRotation(LocalModelFetch(func(req *http.Request) (*http.Response, error) { // G399
		s := defaultNetSettings()
		if o.DB != nil {
			if db := o.DB(); db != nil {
				s = loadNetSettings(req.Context(), db)
			}
		}
		loopback := isLoopbackHost(req.URL.Hostname())
		if s.UserAgent != "" && !loopback {
			req.Header.Set("User-Agent", s.UserAgent)
		} else if ua, ok := magpieAgentUA(req.Header); ok {
			req.Header.Set("User-Agent", ua)
		}
		if !loopback {
			s.bypassProxy(req.URL)
		}
		if !loopback && s.Proxy.Enabled && s.Proxy.Type == "system" {
			s.Proxy = o.systemProxy(req)
		}
		if !loopback && invalidProxyURL(s.Proxy) {
			return nil, errInvalidProxyURL
		}
		proxyDesc := ""
		if !loopback {
			proxyDesc = describeProxyServer(s.Proxy)
		}
		var rt http.RoundTripper = envTransport
		if tr, err := transportFor(s, loopback); err == nil {
			rt = tr
		}
		client := &http.Client{Transport: rt, CheckRedirect: checkRedirect}
		// The hint's timeout: <= 0 is no header timer, else clamp(1s, 1h).
		// A call's own x-alma-timeout-ms (the compaction summary's 300000)
		// replaces network.llmTimeout, and the hint headers never reach the
		// provider (takeFetchHintHeaders). x-alma-retry-attempts is dropped:
		// this fetch never retries.
		timeoutMs := s.LLMTimeoutMs
		if v := req.Header.Get(hintTimeoutHeader); v != "" {
			if n, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil && !math.IsNaN(n) && !math.IsInf(n, 0) {
				timeoutMs = n
			}
		}
		if req.Header.Get(hintTimeoutHeader) != "" || req.Header.Get(hintRetryHeader) != "" {
			req = req.Clone(req.Context())
			req.Header.Del(hintTimeoutHeader)
			req.Header.Del(hintRetryHeader)
		}
		if req.Header.Get(hintServiceTier) != "" {
			req = withServiceTier(req)
		}
		// The configured header timer is what Settings → Network shows; the
		// effective timer is the bound actually enforced (T-558): 0 is no
		// longer an unbounded wait, and an explicit value is capped at the
		// safety maximum (a model server on this machine gets the longer one).
		local := req.Context().Value(localModelKey{}) != nil
		timeoutMs = localHeaderLimit(req.Context(), timeoutMs)
		if timeoutMs <= 0 {
			timeoutMs = 0
		} else {
			timeoutMs = jsClamp(timeoutMs, 1_000, maxLLMTimerMs)
		}
		effectiveHeaderMs, headerSource := effectiveLLMHeaderTimeout(timeoutMs, local)
		var logPrefix string
		if s.RequestLog {
			logPrefix = fmt.Sprintf("%s %s%s", strings.ToUpper(orGET(req.Method)), req.URL.Host, req.URL.Path)
			if proxyDesc != "" {
				logPrefix += " via=" + proxyDesc
			}
		}

		// Hard request-body cap: an oversized context fails fast with a
		// message the turn shows the user instead of wedging the tunnel.
		if req.Body != nil && req.Body != http.NoBody && req.ContentLength > maxLLMRequestBodyBytes {
			o.logRequest(logPrefix, fmt.Sprintf("attempt 1/1 timeout=%sms -> FAILED before send: request body %s exceeds %s", fmtMs(timeoutMs), fmtBytes(req.ContentLength), fmtBytes(maxLLMRequestBodyBytes)))
			return nil, errRequestTooLarge(req.ContentLength)
		}

		ctx, cancel := context.WithCancel(req.Context())
		p := newLLMPhaseTracker(cancel, effectiveHeaderMs, proxyDesc)
		p.startTotal()
		body := req.Body
		if body != nil && body != http.NoBody {
			req = req.Clone(ctx)
			req.Body = &llmProgressBody{rc: body, p: p}
		} else {
			req = req.WithContext(ctx)
			p.finishUpload()
		}
		p.armUpload(req.ContentLength)
		started := time.Now()
		resp, err := client.Do(req)
		p.responseArrived()
		elapsed := time.Since(started).Milliseconds()
		if reason := p.abortedReason(); reason != "" {
			if err == nil && resp != nil {
				resp.Body.Close()
			}
			cancel()
			p.stopAll()
			label := phaseLabel(reason)
			o.logRequest(logPrefix, fmt.Sprintf("attempt 1/1 timeout=%sms -> FAILED after %dms: %s", fmtMs(timeoutMs), elapsed, label))
			return nil, errors.New(p.errorMessage(reason, timeoutMs, effectiveHeaderMs, headerSource))
		}
		if err != nil {
			p.stopAll()
			cancel()
			why := err.Error()
			if req.Context().Err() != nil {
				why = "aborted by caller"
			}
			o.logRequest(logPrefix, fmt.Sprintf("attempt 1/1 timeout=%sms -> FAILED after %dms: %s", fmtMs(timeoutMs), elapsed, why))
			if pt := (*proxyTunnelError)(nil); errors.As(err, &pt) && req.Context().Err() == nil {
				return nil, requestCancelledError{cause: pt}
			}
			return nil, err
		}
		o.logRequest(logPrefix, fmt.Sprintf("attempt 1/1 timeout=%sms -> HTTP %d headers in %dms", fmtMs(timeoutMs), resp.StatusCode, elapsed))
		resp.Body = &llmDeadlineBody{ReadCloser: resp.Body, p: p, cancel: cancel}
		return resp, nil
	}))
}

// Segmented model-request bounds (T-558). A request is bounded in each phase
// so a stalled tunnel / upload / silent upstream cannot keep a turn
// generating forever:
//
//   - connect: llmConnectTimeoutMs (10s dial) + TLS handshake (15s), netfetch.go
//   - upload: no body write progress for llmUploadStall (20s), or the whole
//     body taking longer than llmUploadTotal (120s)
//   - response headers / first byte: effectiveLLMHeaderTimeout — the
//     configured network.llmTimeout when set, else 300s; capped at 600s
//     (15 min for a model server on this machine/LAN, which reads a long
//     prompt in silence). The timer starts once the request body is uploaded,
//     so a large slow context does not eat the first-byte budget.
//   - whole request: llmRequestTotal (20 min) — the stream's own silence is
//     bounded by turns/watchdog.go (60s, 4x reasoning, 3x image gen, 5x cron)
//     and the 4h turn cap; a successor chunk resets that watchdog, not this.
//
// Values chosen so a healthy large context (a few MB over a normal link,
// seconds to upload) and a slow reasoning first token (minutes) fit with room
// to spare, while a dead tunnel fails in ~20s and no phase waits forever.
var (
	llmUploadStall  = 20 * time.Second
	llmUploadTotal  = 120 * time.Second
	llmRequestTotal = 20 * time.Minute
)

const (
	llmHeaderDefaultMs     = 300_000 // DEFAULT_LLM_TIMEOUT_MS
	llmHeaderMaxMs         = 600_000 // 10 min ceiling for remote providers
	llmLocalHeaderMaxMs    = 900_000 // 15 min ceiling for a local model server
	maxLLMRequestBodyBytes = 24 << 20
)

// effectiveLLMHeaderTimeout is the bound armed for the wait for response
// headers: the configured value (10s–cap) when set, else the default safety
// cap. A caller-configured 0 used to mean "no limit"; it now gets the cap so
// no request can wait forever.
func effectiveLLMHeaderTimeout(configured float64, local bool) (float64, string) {
	max := float64(llmHeaderMaxMs)
	if local {
		max = llmLocalHeaderMaxMs
	}
	switch {
	case math.IsNaN(configured) || math.IsInf(configured, 0) || configured <= 0:
		if local {
			return max, "local model safety cap"
		}
		return float64(llmHeaderDefaultMs), "default safety cap"
	case local && configured >= llmHeaderDefaultMs:
		return max, "local model safety cap"
	case configured < 1_000:
		return 1_000, "per-request timeout"
	case configured > max:
		return max, "safety cap"
	default:
		return configured, "per-request timeout"
	}
}

// llmPhaseTracker bounds the upload, header and total phases of one request.
// Timers call abort(), which records the first reason and cancels the request
// context — which aborts the HTTP exchange, body write included.
type llmPhaseTracker struct {
	mu       sync.Mutex
	reason   string
	cancel   context.CancelFunc
	proxy    string
	headerMs float64
	sent     int64
	content  int64
	header   *time.Timer
	upStall  *time.Timer
	upTotal  *time.Timer
	total    *time.Timer
	upDone   bool
}

func newLLMPhaseTracker(cancel context.CancelFunc, headerMs float64, proxy string) *llmPhaseTracker {
	return &llmPhaseTracker{cancel: cancel, headerMs: headerMs, proxy: proxy, content: -1}
}

func (p *llmPhaseTracker) abort(reason string) {
	p.mu.Lock()
	if p.reason == "" {
		p.reason = reason
		p.mu.Unlock()
		p.cancel()
		return
	}
	p.mu.Unlock()
}

func (p *llmPhaseTracker) startTotal() {
	if llmRequestTotal > 0 {
		p.mu.Lock()
		if p.reason == "" {
			p.total = time.AfterFunc(llmRequestTotal, func() { p.abort("request_timeout") })
		}
		p.mu.Unlock()
	}
}

// armUpload starts the upload stall/total timers for a request carrying a
// body (contentLength < 0: unknown length, still bounded).
func (p *llmPhaseTracker) armUpload(contentLength int64) {
	if contentLength == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.reason != "" || p.upDone {
		return
	}
	p.content = contentLength
	if llmUploadStall > 0 {
		p.upStall = time.AfterFunc(llmUploadStall, func() { p.abort("upload_stalled") })
	}
	if llmUploadTotal > 0 {
		p.upTotal = time.AfterFunc(llmUploadTotal, func() { p.abort("upload_timeout") })
	}
}

// progress is one Read from the request body. The transport reads the body as
// it writes it, so a blocked socket stops these reads and the stall timer
// fires; a body larger than the cap aborts as soon as it is noticed.
func (p *llmPhaseTracker) progress(n int) {
	if n <= 0 {
		return
	}
	p.mu.Lock()
	p.sent += int64(n)
	tooLarge := p.sent > maxLLMRequestBodyBytes && p.reason == "" && !p.upDone
	if !tooLarge && p.reason == "" && !p.upDone && llmUploadStall > 0 {
		if p.upStall != nil {
			p.upStall.Stop()
		}
		p.upStall = time.AfterFunc(llmUploadStall, func() { p.abort("upload_stalled") })
	}
	p.mu.Unlock()
	if tooLarge {
		p.abort("too_large")
	}
}

// finishUpload stops the upload timers and starts the header timer: the
// first-byte budget begins once the body is on the wire.
func (p *llmPhaseTracker) finishUpload() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.upDone {
		return
	}
	p.upDone = true
	if p.upStall != nil {
		p.upStall.Stop()
		p.upStall = nil
	}
	if p.upTotal != nil {
		p.upTotal.Stop()
		p.upTotal = nil
	}
	if p.reason == "" && p.header == nil && p.headerMs > 0 {
		p.header = time.AfterFunc(time.Duration(p.headerMs*float64(time.Millisecond)), func() { p.abort("header_timeout") })
	}
}

// responseArrived stops the upload/header timers once client.Do returned.
func (p *llmPhaseTracker) responseArrived() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.upDone = true
	if p.upStall != nil {
		p.upStall.Stop()
		p.upStall = nil
	}
	if p.upTotal != nil {
		p.upTotal.Stop()
		p.upTotal = nil
	}
	if p.header != nil {
		p.header.Stop()
		p.header = nil
	}
}

func (p *llmPhaseTracker) stopAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.upDone = true
	if p.upStall != nil {
		p.upStall.Stop()
		p.upStall = nil
	}
	if p.upTotal != nil {
		p.upTotal.Stop()
		p.upTotal = nil
	}
	if p.header != nil {
		p.header.Stop()
		p.header = nil
	}
	if p.total != nil {
		p.total.Stop()
		p.total = nil
	}
}

func (p *llmPhaseTracker) abortedReason() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.reason
}

func phaseLabel(reason string) string {
	switch reason {
	case "header_timeout":
		return "header timeout"
	case "upload_stalled":
		return "upload stalled"
	case "upload_timeout":
		return "upload timeout"
	case "too_large":
		return "request too large"
	case "request_timeout":
		return "request total timeout"
	}
	return reason
}

func fmtBytes(n int64) string {
	if n >= 1<<20 {
		return fmt.Sprintf("%.1f MB", float64(n)/(1<<20))
	}
	return fmt.Sprintf("%d KB", (n+1023)/1024)
}

func (p *llmPhaseTracker) errorMessage(reason string, configured, effective float64, source string) string {
	p.mu.Lock()
	sent, content := p.sent, p.content
	p.mu.Unlock()
	var msg string
	switch reason {
	case "header_timeout":
		switch {
		case configured <= 0:
			msg = fmt.Sprintf("Request timeout: no response headers within %ds (default safety cap; network.llmTimeout is 0 — Settings → Network → AI Generation Timeouts)", int(math.Floor(effective/1000+0.5)))
		case effective != configured:
			msg = fmt.Sprintf("Request timeout: no response headers within %ds (capped from %ds; network.llmTimeout — Settings → Network → AI Generation Timeouts)", int(math.Floor(effective/1000+0.5)), int(math.Floor(configured/1000+0.5)))
		default:
			msg = llmTimeoutMessage(effective)
		}
	case "upload_stalled":
		msg = fmt.Sprintf("Request body upload stalled: no progress for %ds (sent %s of %s). The connection to the model provider stopped draining; the turn was ended.", int(llmUploadStall.Seconds()), fmtBytes(sent), fmtByteCount(content))
	case "upload_timeout":
		msg = fmt.Sprintf("Request body upload timed out after %ds (sent %s of %s).", int(llmUploadTotal.Seconds()), fmtBytes(sent), fmtByteCount(content))
	case "too_large":
		msg = errRequestTooLarge(sent).Error()
	case "request_timeout":
		msg = fmt.Sprintf("Model request exceeded the %d-minute total limit; the turn was ended.", int(llmRequestTotal.Minutes()))
	default:
		msg = "Model request failed: " + reason
	}
	if p.proxy != "" && reason != "too_large" {
		msg += " [via " + p.proxy + "]"
	}
	return msg
}

func fmtByteCount(n int64) string {
	if n < 0 {
		return "unknown size"
	}
	return fmtBytes(n)
}

func errRequestTooLarge(n int64) error {
	return fmt.Errorf("Request too large: request body is %s (limit %s) — the context or attachments for this turn must be reduced", fmtBytes(n), fmtBytes(maxLLMRequestBodyBytes))
}

type llmProgressBody struct {
	rc io.ReadCloser
	p  *llmPhaseTracker
}

func (b *llmProgressBody) Read(buf []byte) (int, error) {
	n, err := b.rc.Read(buf)
	if n > 0 {
		b.p.progress(n)
	}
	if err == io.EOF {
		b.p.finishUpload()
	}
	return n, err
}

func (b *llmProgressBody) Close() error { return b.rc.Close() }

// llmDeadlineBody keeps the total-request timer alive while the response body
// streams, reports a clear error when it fires, and cancels/cleans up on Close.
type llmDeadlineBody struct {
	io.ReadCloser
	p      *llmPhaseTracker
	cancel context.CancelFunc
}

func (b *llmDeadlineBody) Read(buf []byte) (int, error) {
	n, err := b.ReadCloser.Read(buf)
	if err != nil && err != io.EOF {
		if reason := b.p.abortedReason(); reason == "request_timeout" {
			b.p.stopAll()
			return n, errors.New(b.p.errorMessage(reason, 0, 0, ""))
		}
	}
	return n, err
}

func (b *llmDeadlineBody) Close() error {
	err := b.ReadCloser.Close()
	b.p.stopAll()
	b.cancel()
	return err
}

func orGET(m string) string {
	if m == "" {
		return "GET"
	}
	return m
}

func fmtMs(ms float64) string { return fmt.Sprint(ms) }

// llmTimeoutMessage is the header-timeout error under a per-request timeout
// (describeTimeoutSource with almaTimeoutMs set).
func llmTimeoutMessage(ms float64) string {
	return fmt.Sprintf("Request timeout: no response headers within %ds (per-request timeout; AI generation uses network.llmTimeout — Settings → Network → AI Generation Timeouts, 10s–%dh, 0 = no limit)",
		int(math.Floor(ms/1000+0.5)), maxLLMTimerMs/3_600_000)
}

type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}

var requestLogMu sync.Mutex

// logRequest is network.ts logRequest: console, debug stream, and the log
// file, rotated once (.1) past 5 MB.
func (o LLMFetchOptions) logRequest(prefix, rest string) {
	if prefix == "" {
		return
	}
	line := prefix + " " + rest
	stamped := time.Now().UTC().Format("2006-01-02T15:04:05.000Z") + " " + line
	log.Printf("[net] %s", line)
	if o.Debug != nil {
		o.Debug(stamped)
	}
	if o.DataDir == "" {
		return
	}
	file := filepath.Join(o.DataDir, requestLogFile)
	requestLogMu.Lock()
	defer requestLogMu.Unlock()
	if st, err := os.Stat(file); err == nil && st.Size() > requestLogMaxBytes {
		_ = os.Rename(file, file+".1")
	}
	f, err := os.OpenFile(file, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		log.Printf("[net] request log write failed: %v", err)
		return
	}
	defer f.Close()
	if _, err := f.WriteString(stamped + "\n"); err != nil {
		log.Printf("[net] request log write failed: %v", err)
	}
}

// withServiceTier is network-hints.ts applyServiceTierHint: the hint is
// taken off and, for "priority", service_tier goes on a JSON body that
// names a model and no tier of its own (Fast on a gateway's model).
func withServiceTier(req *http.Request) *http.Request {
	tier := req.Header.Get(hintServiceTier)
	req = req.Clone(req.Context())
	req.Header.Del(hintServiceTier)
	if tier != "priority" || req.Body == nil || req.Body == http.NoBody {
		return req
	}
	raw, err := io.ReadAll(req.Body)
	req.Body.Close()
	body := raw
	if err == nil {
		if v, perr := jsonx.Parse(raw); perr == nil {
			if o, ok := jsonx.AsObject(v); ok {
				if _, named := o.Val("model").(string); named && !o.Has("service_tier") {
					o.Set("service_tier", tier)
					body = jsonx.Marshal(o)
				}
			}
		}
	}
	req.Body = io.NopCloser(bytes.NewReader(body))
	req.ContentLength = int64(len(body))
	req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(body)), nil }
	return req
}
