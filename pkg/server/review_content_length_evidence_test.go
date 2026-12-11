package server

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	stdhttputil "net/http/httputil"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	ptypes "github.com/traefik/paerser/types"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	"github.com/traefik/traefik/v3/pkg/config/runtime"
	"github.com/traefik/traefik/v3/pkg/config/static"
	"github.com/traefik/traefik/v3/pkg/proxy"
	"github.com/traefik/traefik/v3/pkg/proxy/httputil"
	"github.com/traefik/traefik/v3/pkg/server/service"
	"github.com/traefik/traefik/v3/pkg/tcp"
	th "github.com/traefik/traefik/v3/pkg/testhelpers"
	traefiktls "github.com/traefik/traefik/v3/pkg/tls"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

// probeBackend records what the proxied service saw, including the marker header the fast proxy
// implementation adds when its debug mode is on.
type probeBackend struct {
	mu sync.Mutex

	reached       bool
	readDone      bool
	fastProxyMark string
	contentLength int64
	body          string
	bodyReadErr   string
}

func newProbeBackend(t *testing.T) (*httptest.Server, *probeBackend) {
	t.Helper()

	rec := &probeBackend{}

	backend := httptest.NewUnstartedServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		rec.mu.Lock()
		rec.reached = true
		rec.fastProxyMark = req.Header.Get("X-Traefik-Fast-Proxy")
		rec.contentLength = req.ContentLength
		rec.mu.Unlock()

		body, err := io.ReadAll(req.Body)

		errMsg := ""
		if err != nil {
			errMsg = err.Error()
		}

		rec.mu.Lock()
		rec.body = string(body)
		rec.bodyReadErr = errMsg
		rec.readDone = true
		rec.mu.Unlock()

		rw.WriteHeader(http.StatusBadRequest)
		_, _ = rw.Write([]byte(backendBody))
	}))
	backend.Start()
	t.Cleanup(func() {
		backend.CloseClientConnections()
		backend.Close()
	})

	return backend, rec
}

func (p *probeBackend) snapshot() (bool, bool, string, int64, string, string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.reached, p.readDone, p.fastProxyMark, p.contentLength, p.body, p.bodyReadErr
}

// waitReadDone waits for the service to be done with the request body, which happens
// asynchronously from the answer the client gets.
func (p *probeBackend) waitReadDone(t *testing.T) (bool, string, int64, string, string) {
	t.Helper()

	require.Eventually(t, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()

		return p.readDone
	}, 10*time.Second, 20*time.Millisecond, "the service never finished reading the request body")

	reached, _, mark, contentLength, body, readErr := p.snapshot()

	return reached, mark, contentLength, body, readErr
}

// startEntrypointWithBuilder is the wiring of startProxiedEntrypoint with the proxy builder of the
// caller's choice, so that it can be the one cmd/traefik/traefik.go installs.
func startEntrypointWithBuilder(t *testing.T, backendURL string, withTLS bool, newProxyBuilder func(transportManager *service.TransportManager) service.ProxyBuilder) *TCPEntryPoint {
	t.Helper()

	staticConfiguration := static.Configuration{
		EntryPoints: map[string]*static.EntryPoint{"web": {Address: "127.0.0.1:0"}},
	}
	staticConfiguration.EntryPoints["web"].SetDefaults()
	staticConfiguration.EntryPoints["web"].Transport.LifeCycle.GraceTimeOut = ptypes.Duration(100 * time.Millisecond)

	dynamicConfiguration := th.BuildConfiguration(
		th.WithRouters(
			th.WithRouter("foo",
				th.WithEntryPoints("web"),
				th.WithServiceName("bar"),
				th.WithRule("Host(`localhost`) && Path(`/badrequest`)")),
		),
		th.WithServices(
			th.WithService("bar", th.WithServiceServersLoadBalancer(th.WithServers(th.WithServer(backendURL)))),
		),
	)
	if withTLS {
		dynamicConfiguration.Routers["foo"].TLS = &dynamic.RouterTLSConfig{}
	}

	transportManager := service.NewTransportManager(nil, false)
	transportManager.Update(map[string]*dynamic.ServersTransport{"default@internal": {}})

	proxyBuilder := newProxyBuilder(transportManager)

	tlsManager := traefiktls.NewManager(nil)
	tlsManager.UpdateConfigs(t.Context(), nil, map[string]traefiktls.Options{"default": traefiktls.DefaultTLSOptions}, nil)

	managerFactory := service.NewManagerFactory(staticConfiguration, nil, nil, transportManager, proxyBuilder, nil, tlsManager)

	dialerManager := tcp.NewDialerManager(nil)
	dialerManager.Update(map[string]*dynamic.TCPServersTransport{"default@internal": {}})

	routerFactory, err := NewRouterFactory(staticConfiguration, managerFactory, tlsManager, nil, nil, dialerManager)
	require.NoError(t, err)

	conf := mergeConfiguration(dynamic.Configurations{"file": {HTTP: dynamicConfiguration}}, nil)
	conf = applyModel(conf)
	if conf.HTTP != nil {
		conf.HTTP.Routers = resolveHTTPTLSOptions(conf.HTTP.Routers, false)
	}

	routers, _ := routerFactory.CreateRouters(runtime.NewConfig(conf))

	entryPoint, err := NewTCPEntryPoint(t.Context(), "web", staticConfiguration.EntryPoints["web"], nil, nil)
	require.NoError(t, err)

	go entryPoint.Start(t.Context())
	entryPoint.SwitchRouter(routers["web"])

	require.Eventually(t, func() bool {
		conn, err := net.Dial("tcp", entryPoint.listener.Addr().String())
		if err != nil {
			return false
		}
		return conn.Close() == nil
	}, 10*time.Second, 20*time.Millisecond, "entry point never started")

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		entryPoint.Shutdown(ctx)
	})

	return entryPoint
}

func misdeclaredBodyRequest(t *testing.T, entryPoint *TCPEntryPoint, withTLS bool) (*http.Response, error) {
	t.Helper()

	client := h2Client(withTLS)
	t.Cleanup(client.CloseIdleConnections)

	scheme := "http"
	if withTLS {
		scheme = "https"
	}

	req, err := http.NewRequest(http.MethodPut, fmt.Sprintf("%s://%s/badrequest", scheme, entryPointHost(entryPoint)), io.NopCloser(strings.NewReader(sentBody)))
	if err != nil {
		return nil, err
	}
	req.ContentLength = declaredBody

	return client.Do(req.WithContext(t.Context()))
}

// TestReviewWrongContentLengthStillReachesBackend says which component answers the fixed request:
// the backend is contacted and answers its own 400, and what the client gets is Traefik's error
// page (Go's http.Error page would end with a newline). The malformed request is forwarded before
// the mismatch is noticed, so a non-idempotent method has its side effect on the service.
func TestReviewWrongContentLengthStillReachesBackend(t *testing.T) {
	t.Parallel()

	backend, rec := newProbeBackend(t)
	entryPoint := startEntrypointWithBuilder(t, backend.URL, true, func(transportManager *service.TransportManager) service.ProxyBuilder {
		return httputil.NewProxyBuilder(transportManager, nil)
	})

	resp, err := misdeclaredBodyRequest(t, entryPoint, true)
	require.NoError(t, err)

	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	reached, mark, contentLength, gotBody, readErr := rec.waitReadDone(t)

	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
	assert.Equal(t, http.StatusText(http.StatusBadRequest), string(body))

	assert.True(t, reached, "the service was not contacted")
	assert.Empty(t, mark, "the fast proxy implementation was used")
	assert.EqualValues(t, declaredBody, contentLength)
	assert.Equal(t, sentBody, gotBody)
	assert.Equal(t, "unexpected EOF", readErr)
}

// TestReviewFastProxyWrongContentLengthRelaysBackendResponse runs the reported request through the
// other implementation of service.ProxyBuilder: with --experimental.fastProxy=true,
// cmd/traefik/traefik.go:308 hands a SmartBuilder to the service manager factory, and a plain
// http:// backend is served by pkg/proxy/fast instead of the stdlib reverse proxy. That path never
// saw a 502 for this request, and ComputeStatusCode is not on it: it relays the response of the
// service, and the declared body is dropped on the way out (content-length 0, nothing read).
func TestReviewFastProxyWrongContentLengthRelaysBackendResponse(t *testing.T) {
	t.Parallel()

	backend, rec := newProbeBackend(t)

	entryPoint := startEntrypointWithBuilder(t, backend.URL, false, func(transportManager *service.TransportManager) service.ProxyBuilder {
		httputilBuilder := httputil.NewProxyBuilder(transportManager, nil)
		smartBuilder := proxy.NewSmartBuilder(transportManager, httputilBuilder, static.FastProxyConfig{Debug: true})
		smartBuilder.Update(map[string]*dynamic.ServersTransport{"default@internal": {}})

		return smartBuilder
	})

	resp, err := misdeclaredBodyRequest(t, entryPoint, false)
	require.NoError(t, err)

	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	reached, mark, contentLength, gotBody, readErr := rec.waitReadDone(t)

	require.True(t, reached, "the request never reached the backend")
	require.Equal(t, "enabled", mark, "the fast proxy implementation was not used")

	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
	assert.Equal(t, backendBody, string(body))

	assert.EqualValues(t, 0, contentLength)
	assert.Empty(t, gotBody)
	assert.Empty(t, readErr)
}

// TestReviewWrongContentLengthErrorShape checks, on the stdlib reverse proxy built the way
// pkg/proxy/httputil/proxy.go builds it, what ErrorHandlerWithContext really receives for the
// reported request: the HTTP/2 server error, wrapped by the body copy into the backend connection.
func TestReviewWrongContentLengthErrorShape(t *testing.T) {
	t.Parallel()

	h2cProtocols := new(http.Protocols)
	h2cProtocols.SetUnencryptedHTTP2(true)

	backend := httptest.NewUnstartedServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		_, _ = io.ReadAll(req.Body)
		rw.WriteHeader(http.StatusBadRequest)
		_, _ = rw.Write([]byte(backendBody))
	}))
	backend.Start()
	t.Cleanup(backend.Close)

	errCh := make(chan error, 1)
	http1Protocols := new(http.Protocols)
	http1Protocols.SetHTTP1(true)

	proxy := httptest.NewUnstartedServer(&stdhttputil.ReverseProxy{
		Director: func(req *http.Request) {
			req.URL.Scheme = "http"
			req.URL.Host = backend.Listener.Addr().String()
		},
		Transport: &http.Transport{Protocols: http1Protocols},
		ErrorHandler: func(_ http.ResponseWriter, _ *http.Request, err error) {
			select {
			case errCh <- err:
			default:
			}
		},
	})
	proxy.Config.Protocols = h2cProtocols
	proxy.Start()
	t.Cleanup(proxy.Close)

	req, err := http.NewRequest(http.MethodPut, proxy.URL+"/badrequest", io.NopCloser(strings.NewReader(sentBody)))
	require.NoError(t, err)
	req.ContentLength = declaredBody

	client := &http.Client{Transport: &http2.Transport{AllowHTTP: true, DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
		var d net.Dialer

		return d.DialContext(ctx, network, addr)
	}}}
	t.Cleanup(client.CloseIdleConnections)

	resp, err := client.Do(req.WithContext(t.Context()))
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	var got error
	select {
	case got = <-errCh:
	case <-time.After(10 * time.Second):
		t.Fatal("the reverse proxy error handler was not called")
	}

	t.Logf("error handed to the error handler: %T %v", got, got)

	var opErr *net.OpError
	require.ErrorAs(t, got, &opErr)
	assert.Equal(t, "readfrom", opErr.Op)
	assert.Equal(t, "tcp", opErr.Net)
	assert.Contains(t, got.Error(), "request declared a Content-Length of ")
	assert.Equal(t, http.StatusBadRequest, httputil.ComputeStatusCode(got))
}

// TestReviewRawH2BodyLongerThanDeclared drives the adjacent condition, a body *longer* than the
// announced content-length, with a raw HTTP/2 framer: golang.org/x/net/http2 refuses to send such a
// request from its own Transport, so the frames are written by hand. It records what the client
// really gets back.
func TestReviewRawH2BodyLongerThanDeclared(t *testing.T) {
	t.Parallel()

	backend, rec := newProbeBackend(t)
	entryPoint := startEntrypointWithBuilder(t, backend.URL, false, func(transportManager *service.TransportManager) service.ProxyBuilder {
		return httputil.NewProxyBuilder(transportManager, nil)
	})

	conn, err := net.Dial("tcp", entryPoint.listener.Addr().String())
	require.NoError(t, err)
	defer conn.Close()

	if _, err := io.WriteString(conn, "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"); err != nil {
		require.NoError(t, err)
	}

	wf := http2.NewFramer(conn, nil)
	require.NoError(t, wf.WriteSettings())

	var hdr bytes.Buffer
	enc := hpack.NewEncoder(&hdr)
	for _, f := range [][2]string{
		{":method", "PUT"},
		{":scheme", "http"},
		{":authority", "localhost"},
		{":path", "/badrequest"},
		{"content-length", "2"},
	} {
		require.NoError(t, enc.WriteField(hpack.HeaderField{Name: f[0], Value: f[1]}))
	}

	require.NoError(t, wf.WriteHeaders(http2.HeadersFrameParam{StreamID: 1, BlockFragment: hdr.Bytes(), EndHeaders: true}))
	require.NoError(t, wf.WriteData(1, true, []byte("[]xxx")))

	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))

	rf := http2.NewFramer(nil, bufio.NewReader(conn))

	status := 0
	rst := http2.ErrCodeNo
frames:
	for {
		frame, err := rf.ReadFrame()
		if err != nil {
			t.Logf("frames read: status=%d rst=%v err=%v", status, rst, err)
			break
		}

		switch fr := frame.(type) {
		case *http2.MetaHeadersFrame:
			for _, hf := range fr.Fields {
				if hf.Name == ":status" {
					status, _ = strconv.Atoi(hf.Value)
				}
			}

			if status != 0 {
				break frames
			}
		case *http2.RSTStreamFrame:
			if fr.StreamID == 1 {
				rst = fr.ErrCode

				break frames
			}
		}
	}

	reached, readDone, mark, contentLength, gotBody, readErr := rec.snapshot()
	t.Logf("frames read: status=%d rst=%v", status, rst)
	t.Logf("backend reached=%v readDone=%v fast-proxy=%q content-length=%d body=%q read-error=%q",
		reached, readDone, mark, contentLength, gotBody, readErr)

	assert.Equal(t, 0, status, "the client received a response status")
	assert.Equal(t, http2.ErrCodeProtocol, rst, "the stream was not reset with a protocol error")
}

// TestReviewTLSHTTP1WrongContentLengthIsNotAnswered is the HTTP/1.1 half of the report over the TLS
// entry point, which is what the reporter used.
func TestReviewTLSHTTP1WrongContentLengthIsNotAnswered(t *testing.T) {
	t.Parallel()

	backend, _ := newProbeBackend(t)
	entryPoint := startEntrypointWithBuilder(t, backend.URL, true, func(transportManager *service.TransportManager) service.ProxyBuilder {
		return httputil.NewProxyBuilder(transportManager, nil)
	})

	dialer := &tls.Dialer{Config: &tls.Config{InsecureSkipVerify: true, NextProtos: []string{"http/1.1"}, ServerName: "localhost"}}
	conn, err := dialer.DialContext(t.Context(), "tcp", entryPoint.listener.Addr().String())
	require.NoError(t, err)
	defer conn.Close()

	if proto := conn.(*tls.Conn).ConnectionState().NegotiatedProtocol; proto != "http/1.1" {
		t.Fatalf("ALPN negotiated %q, expected http/1.1", proto)
	}

	request := "PUT /badrequest HTTP/1.1\r\n" +
		"Host: localhost\r\n" +
		"Content-Type: application/x-www-form-urlencoded\r\n" +
		fmt.Sprintf("Content-Length: %d\r\n", declaredBody) +
		"\r\n" +
		sentBody

	_, err = conn.Write([]byte(request))
	require.NoError(t, err)

	require.NoError(t, conn.SetReadDeadline(time.Now().Add(3*time.Second)))

	out := make([]byte, 1)
	_, err = conn.Read(out)

	var netErr net.Error
	require.ErrorAs(t, err, &netErr)
	assert.True(t, netErr.Timeout(), "traefik answered %q", string(out))
}
