package integration_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/AndreaBozzo/publish-barrier/internal/lab"
)

type fault int

const (
	passThrough fault = iota
	gatewayTimeout
	dropConnection
	holdResponse
	timeoutBeforeForward
	dropWithKeepAlive
	rejectBeforeForward
)

func isCommitPath(path string) bool {
	return strings.HasSuffix(path, "/tables/orders") || strings.HasSuffix(path, "/tables/order_lines") ||
		strings.HasSuffix(path, "/transactions/commit")
}

const timeoutBody = `{"error":{"code":504,"type":"GatewayTimeout","message":"proxy withheld the commit response"}}`

type commitProxy struct {
	catalogURL string
	applied    chan struct{}
	mu         sync.Mutex
	statuses   []int
	keys       []string
	paths      []string
	preempted  bool
}

func newCommitProxy(t *testing.T, mode fault, mainOnly bool, afterApplied func() error) *commitProxy {
	t.Helper()
	target, err := url.Parse(lab.Defaults().CatalogURL)
	must(t, err)
	p := &commitProxy{applied: make(chan struct{})}
	proxy := &httputil.ReverseProxy{
		Rewrite: func(req *httputil.ProxyRequest) {
			req.Out.URL.Scheme = target.Scheme
			req.Out.URL.Host = target.Host
			// Lakekeeper constructs the /v1/config URI override from Host.
			req.Out.Host = req.In.Host
		},
		ModifyResponse: func(resp *http.Response) error {
			if mode == dropConnection {
				// Expose EOF to the caller. With keep-alive, net/http can replay
				// the keyed POST after losing the response on a reused connection.
				resp.Header.Set("Connection", "close")
			}
			if resp.Request.Method != http.MethodPost || !isCommitPath(resp.Request.URL.Path) {
				return nil
			}
			if mainOnly && resp.Request.Header.Get("X-Lab-Main-Commit") != "yes" {
				return nil
			}
			p.mu.Lock()
			p.statuses = append(p.statuses, resp.StatusCode)
			p.keys = append(p.keys, resp.Request.Header.Get("Idempotency-Key"))
			p.paths = append(p.paths, resp.Request.URL.Path)
			first := len(p.statuses) == 1
			p.mu.Unlock()
			if !first || (resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent) ||
				mode == passThrough || mode == timeoutBeforeForward || mode == rejectBeforeForward {
				return nil
			}
			// Read and close the upstream response before signalling application.
			_, err := io.Copy(io.Discard, resp.Body)
			if err != nil {
				return err
			}
			resp.Body.Close()
			close(p.applied)
			if afterApplied != nil {
				if err := afterApplied(); err != nil {
					t.Error(err)
				}
			}
			switch mode {
			case gatewayTimeout:
				resp.StatusCode = http.StatusGatewayTimeout
				resp.Status = "504 Gateway Timeout"
				resp.Header = http.Header{"Content-Type": {"application/json"}}
				resp.ContentLength = int64(len(timeoutBody))
				resp.Body = io.NopCloser(strings.NewReader(timeoutBody))
				return nil
			case holdResponse:
				<-resp.Request.Context().Done()
			}
			return errDropResponse
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			if errors.Is(err, errDropResponse) {
				panic(http.ErrAbortHandler)
			}
			http.Error(w, err.Error(), http.StatusBadGateway)
		},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodPost && isCommitPath(req.URL.Path) {
			body, err := io.ReadAll(req.Body)
			req.Body.Close()
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			var payload struct {
				Updates []struct {
					Action string `json:"action"`
					Ref    string `json:"ref-name"`
				} `json:"updates"`
			}
			if err := json.Unmarshal(body, &payload); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			// Stage commits have an add-snapshot update as well as a ref update.
			main := strings.HasSuffix(req.URL.Path, "/transactions/commit")
			for _, update := range payload.Updates {
				main = main || (update.Action == "set-snapshot-ref" && update.Ref == "main")
			}
			if main {
				req.Header.Set("X-Lab-Main-Commit", "yes")
				if mode == timeoutBeforeForward || mode == rejectBeforeForward {
					p.mu.Lock()
					first := !p.preempted
					p.preempted = true
					p.mu.Unlock()
					if first {
						w.Header().Set("Content-Type", "application/json")
						if mode == rejectBeforeForward {
							w.WriteHeader(http.StatusBadRequest)
							_, _ = io.WriteString(w, `{"error":{"code":400,"type":"BadRequest","message":"proxy rejected the commit before forwarding"}}`)
						} else {
							w.WriteHeader(http.StatusGatewayTimeout)
							_, _ = io.WriteString(w, timeoutBody)
						}
						return
					}
				}
			}
			req.Body = io.NopCloser(bytes.NewReader(body))
		}
		proxy.ServeHTTP(w, req)
	}))
	t.Cleanup(server.Close)
	p.catalogURL = server.URL + target.Path
	return p
}

func (p *commitProxy) requireSameKey(t *testing.T) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.keys) != 2 || p.keys[0] == "" || p.keys[0] != p.keys[1] {
		t.Fatal("expected both POSTs to carry the same nonempty idempotency key")
	}
	t.Log("both POSTs carried the same nonempty idempotency key")
}

var errDropResponse = errors.New("test proxy drops response")

func (p *commitProxy) requireStatuses(t *testing.T, want ...int) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	t.Logf("Lakekeeper commit HTTP statuses: %v, paths: %v", p.statuses, p.paths)
	if !reflect.DeepEqual(p.statuses, want) {
		t.Fatalf("commit HTTP statuses = %v, want %v", p.statuses, want)
	}
}

func (p *commitProxy) requireTransaction(t *testing.T, status int) {
	t.Helper()
	p.requireStatuses(t, status)
	p.mu.Lock()
	defer p.mu.Unlock()
	if !strings.HasSuffix(p.paths[0], "/transactions/commit") {
		t.Fatalf("commit path = %s, expected multi-table endpoint", p.paths[0])
	}
}
