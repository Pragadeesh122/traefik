package grpcweb_test

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	"github.com/traefik/traefik/v3/pkg/config/runtime"
	"github.com/traefik/traefik/v3/pkg/config/static"
	"github.com/traefik/traefik/v3/pkg/proxy"
	"github.com/traefik/traefik/v3/pkg/proxy/httputil"
	"github.com/traefik/traefik/v3/pkg/server"
	"github.com/traefik/traefik/v3/pkg/server/service"
	"github.com/traefik/traefik/v3/pkg/tcp"
	th "github.com/traefik/traefik/v3/pkg/testhelpers"
	tm "github.com/traefik/traefik/v3/pkg/tls"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// emptyMessage is a zero-length gRPC length-prefixed message, the request body of the reporter's curl call.
var emptyMessage = []byte{0x00, 0x00, 0x00, 0x00, 0x00}

const (
	binaryFormat = "application/grpc-web+proto"
	textFormat   = "application/grpc-web-text"
)

// newGRPCWebFrontend wires the dynamic configuration of the issue report (a router with the
// grpcWeb middleware in front of an h2c load-balanced service) into the real Traefik routing
// chain, and serves it over a real HTTP/1.1 listener, as the reporter's client reaches it.
// It returns the front-end URL to POST gRPC-Web requests to.
func newGRPCWebFrontend(t *testing.T, target string, allowOrigins []string) string {
	t.Helper()

	staticConfig := static.Configuration{
		EntryPoints: map[string]*static.EntryPoint{"web": {}},
	}

	dynamicConfig := th.BuildConfiguration(
		th.WithRouters(
			th.WithRouter("repro",
				th.WithEntryPoints("web"),
				th.WithRule("PathPrefix(`/`)"),
				th.WithServiceName("repro"),
				th.WithRouterMiddlewares("grpc-web"),
			),
		),
		th.WithMiddlewares(
			th.WithMiddleware("grpc-web", func(m *dynamic.Middleware) {
				m.GrpcWeb = &dynamic.GrpcWeb{AllowOrigins: allowOrigins}
			}),
		),
		th.WithServices(
			th.WithService("repro", th.WithServiceServersLoadBalancer(th.WithServers(th.WithServer(target)))),
		),
	)

	transportManager := service.NewTransportManager(nil, false)
	transportManager.Update(map[string]*dynamic.ServersTransport{"default@internal": {}})

	proxyBuilder := proxy.NewSmartBuilder(transportManager, httputil.NewProxyBuilder(transportManager, nil), static.FastProxyConfig{})

	managerFactory := service.NewManagerFactory(staticConfig, nil, nil, transportManager, proxyBuilder, nil, nil)

	dialerManager := tcp.NewDialerManager(nil)
	dialerManager.Update(map[string]*dynamic.TCPServersTransport{"default@internal": {}})

	factory, err := server.NewRouterFactory(staticConfig, managerFactory, tm.NewManager(nil), nil, nil, dialerManager)
	require.NoError(t, err)

	entryPoints, _ := factory.CreateRouters(runtime.NewConfig(dynamic.Configuration{HTTP: dynamicConfig}))
	require.Contains(t, entryPoints, "web")

	front := httptest.NewServer(entryPoints["web"].GetHTTPHandler())
	t.Cleanup(front.Close)

	return front.URL
}

// postGRPCWeb sends a gRPC-Web request over HTTP/1.1, the way a gRPC-Web client does, and returns
// the raw response body.
func postGRPCWeb(t *testing.T, frontURL, contentType string, body []byte) (string, string, []byte) {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, frontURL+"/repro.v1.Service/Method", bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("content-type", contentType)

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)

	t.Cleanup(func() { _ = resp.Body.Close() })

	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp.Header.Get("grpc-status"), resp.Header.Get("content-type"), raw
}

// h2Response is the HTTP/2 response an h2c backend writes on the wire.
type h2Response struct {
	// headers is the HEADERS frame, sent without END_STREAM when data or trailers are set.
	headers [][2]string
	// data is the DATA frame payload, a length-prefixed gRPC message.
	data []byte
	// trailers is the trailing HEADERS frame, sent with END_STREAM.
	trailers [][2]string
}

// startH2CBackend starts an h2c backend writing exactly the frames of resp, the way the reporter's
// raw node:http2 server does, and returns the URL to use as a load-balancer server.
func startH2CBackend(t *testing.T, resp h2Response) string {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serveH2CBackend(conn, resp)
		}
	}()

	return "h2c://" + ln.Addr().String()
}

func serveH2CBackend(conn net.Conn, resp h2Response) {
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(30 * time.Second))

	reader := bufio.NewReader(conn)
	preface := make([]byte, len(http2.ClientPreface))
	if _, err := io.ReadFull(reader, preface); err != nil || string(preface) != http2.ClientPreface {
		return
	}

	framer := http2.NewFramer(conn, reader)
	if err := framer.WriteSettings(); err != nil {
		return
	}

	for {
		frame, err := framer.ReadFrame()
		if err != nil {
			return
		}

		headers, ok := frame.(*http2.HeadersFrame)
		if !ok || !headers.Header().Flags.Has(http2.FlagHeadersEndHeaders) {
			continue
		}

		final := resp.data == nil && resp.trailers == nil
		if err := writeH2CHeaders(framer, headers.StreamID, resp.headers, final); err != nil {
			return
		}
		if final {
			continue
		}

		if err := framer.WriteData(headers.StreamID, false, resp.data); err != nil {
			return
		}
		if err := writeH2CHeaders(framer, headers.StreamID, resp.trailers, true); err != nil {
			return
		}
	}
}

func writeH2CHeaders(framer *http2.Framer, streamID uint32, fields [][2]string, endStream bool) error {
	var block bytes.Buffer
	encoder := hpack.NewEncoder(&block)
	for _, field := range fields {
		if err := encoder.WriteField(hpack.HeaderField{Name: field[0], Value: field[1]}); err != nil {
			return err
		}
	}

	return framer.WriteHeaders(http2.HeadersFrameParam{StreamID: streamID, BlockFragment: block.Bytes(), EndHeaders: true, EndStream: endStream})
}

// frameRecorder records the frames a backend writes to its clients, to check the shape of the
// response actually put on the wire.
type frameRecorder struct {
	mu    sync.Mutex
	conns []*recordedConn
}

type recordedConn struct {
	net.Conn

	recorder *frameRecorder
	bytes    bytes.Buffer
}

func (c *recordedConn) Write(b []byte) (int, error) {
	c.recorder.mu.Lock()
	c.bytes.Write(b)
	c.recorder.mu.Unlock()

	return c.Conn.Write(b)
}

func (r *frameRecorder) wrap(ln net.Listener) net.Listener {
	return &recordingListener{Listener: ln, recorder: r}
}

// serverFrames returns the frames written by the backend, in order.
func (r *frameRecorder) serverFrames(t *testing.T) []http2.Frame {
	t.Helper()

	r.mu.Lock()
	defer r.mu.Unlock()

	var frames []http2.Frame
	for _, conn := range r.conns {
		framer := http2.NewFramer(nil, bufio.NewReader(bytes.NewReader(conn.bytes.Bytes())))
		framer.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
		for {
			frame, err := framer.ReadFrame()
			if err != nil {
				break
			}
			frames = append(frames, frame)
		}
	}
	return frames
}

type recordingListener struct {
	net.Listener

	recorder *frameRecorder
}

func (l *recordingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}

	recorded := &recordedConn{Conn: conn, recorder: l.recorder}

	l.recorder.mu.Lock()
	l.recorder.conns = append(l.recorder.conns, recorded)
	l.recorder.mu.Unlock()

	return recorded, nil
}

// requireTrailersOnly checks that the backend did answer with a single HEADERS frame carrying
// END_STREAM and the gRPC status, no DATA frame: a trailers-only response in gRPC terms.
func requireTrailersOnly(t *testing.T, recorder *frameRecorder) {
	t.Helper()

	require.Eventually(t, func() bool {
		var header, data int
		for _, frame := range recorder.serverFrames(t) {
			switch frame.(type) {
			case *http2.MetaHeadersFrame:
				header++
			case *http2.DataFrame:
				data++
			}
		}
		return header == 1 && data == 0
	}, 5*time.Second, 10*time.Millisecond, "backend must answer with a single HEADERS frame and no DATA frame")

	for _, frame := range recorder.serverFrames(t) {
		headers, ok := frame.(*http2.MetaHeadersFrame)
		if !ok {
			continue
		}

		require.True(t, headers.StreamEnded())

		var names []string
		for _, field := range headers.Fields {
			names = append(names, field.Name)
		}
		require.Contains(t, names, "grpc-status")
	}
}

// TestGRPCWebTrailersOnlyBinary has the grpcWeb middleware in front of a backend replying with a
// trailers-only response, the raw node:http2 reproducer of issue 13842: the response must be
// headers only, without the empty gRPC-Web trailer frame.
func TestGRPCWebTrailersOnlyBinary(t *testing.T) {
	t.Parallel()

	target := startH2CBackend(t, h2Response{
		headers: [][2]string{
			{":status", "200"},
			{"content-type", "application/grpc"},
			{"grpc-status", "3"},
			{"grpc-message", "trailers-only response"},
		},
	})
	frontURL := newGRPCWebFrontend(t, target, []string{"*"})

	grpcStatus, contentType, body := postGRPCWeb(t, frontURL, binaryFormat, emptyMessage)

	assert.Equal(t, "3", grpcStatus)
	assert.Equal(t, "application/grpc-web", contentType)
	assert.Empty(t, body)
}

// TestGRPCWebTrailersOnlyText is the same trailers-only response reached through the grpc-web-text
// wire format, where the appended frame is base64 encoded.
func TestGRPCWebTrailersOnlyText(t *testing.T) {
	t.Parallel()

	target := startH2CBackend(t, h2Response{
		headers: [][2]string{
			{":status", "200"},
			{"content-type", "application/grpc"},
			{"grpc-status", "3"},
			{"grpc-message", "trailers-only response"},
		},
	})
	frontURL := newGRPCWebFrontend(t, target, []string{"*"})

	request := make([]byte, base64.StdEncoding.EncodedLen(len(emptyMessage)))
	base64.StdEncoding.Encode(request, emptyMessage)

	grpcStatus, contentType, body := postGRPCWeb(t, frontURL, textFormat, request)

	assert.Equal(t, "3", grpcStatus)
	assert.Equal(t, "application/grpc-web-text", contentType)
	assert.Empty(t, decodeGRPCWebText(t, body))
}

func decodeGRPCWebText(t *testing.T, body []byte) []byte {
	t.Helper()

	decoded, err := io.ReadAll(base64.NewDecoder(base64.StdEncoding, bytes.NewReader(body)))
	require.NoError(t, err)

	return decoded
}

// TestGRPCWebTrailersOnlyFromGRPCBackend has the grpcWeb middleware in front of a real gRPC
// backend rejecting the call before sending any message, the setup of the issue body.
func TestGRPCWebTrailersOnlyFromGRPCBackend(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	recorder := &frameRecorder{}
	backend := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, _ grpc.ServerStream) error {
		return status.Error(codes.InvalidArgument, "trailers-only response")
	}))
	go func() { _ = backend.Serve(recorder.wrap(ln)) }()
	t.Cleanup(backend.Stop)

	frontURL := newGRPCWebFrontend(t, "h2c://"+ln.Addr().String(), []string{"*"})

	grpcStatus, contentType, body := postGRPCWeb(t, frontURL, binaryFormat, emptyMessage)

	requireTrailersOnly(t, recorder)
	assert.Equal(t, "3", grpcStatus)
	assert.Equal(t, "application/grpc-web+proto", contentType)
	assert.Empty(t, body)
}

// TestGRPCWebTrailersOnlyKeepsStatusHeaders pins the part of the trailers-only response that must
// survive any change: the gRPC status travels in the response headers.
func TestGRPCWebTrailersOnlyKeepsStatusHeaders(t *testing.T) {
	t.Parallel()

	target := startH2CBackend(t, h2Response{
		headers: [][2]string{
			{":status", "200"},
			{"content-type", "application/grpc"},
			{"grpc-status", "3"},
			{"grpc-message", "trailers-only response"},
		},
	})
	frontURL := newGRPCWebFrontend(t, target, []string{"*"})

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, frontURL+"/repro.v1.Service/Method", bytes.NewReader(emptyMessage))
	require.NoError(t, err)
	req.Header.Set("content-type", binaryFormat)

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "3", resp.Header.Get("grpc-status"))
	assert.Equal(t, "trailers-only response", resp.Header.Get("grpc-message"))
	assert.Equal(t, "application/grpc-web", resp.Header.Get("content-type"))
	assert.Contains(t, resp.Header.Get("access-control-expose-headers"), "grpc-status")
}

// TestGRPCWebMessageAndTrailers keeps the trailer frame when the backend does send trailers: the
// empty frame of the report is the only one that carries nothing.
func TestGRPCWebMessageAndTrailers(t *testing.T) {
	t.Parallel()

	message := []byte{0x00, 0x00, 0x00, 0x00, 0x05, 'h', 'e', 'l', 'l', 'o'}

	target := startH2CBackend(t, h2Response{
		headers: [][2]string{
			{":status", "200"},
			{"content-type", "application/grpc"},
		},
		data: message,
		trailers: [][2]string{
			{"grpc-status", "0"},
			{"grpc-message", "done"},
		},
	})
	frontURL := newGRPCWebFrontend(t, target, []string{"*"})

	_, _, body := postGRPCWeb(t, frontURL, binaryFormat, emptyMessage)

	assert.True(t, bytes.HasPrefix(body, message))
	assert.Contains(t, string(body), "grpc-status: 0")
}

// TestGRPCWebPlainRequestPassesThrough checks that a request the middleware does not take over
// still reaches the backend untouched.
func TestGRPCWebPlainRequestPassesThrough(t *testing.T) {
	t.Parallel()

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("x-backend-content-type", r.Header.Get("content-type"))
		_, _ = w.Write([]byte("plain"))
	}))
	t.Cleanup(backend.Close)

	frontURL := newGRPCWebFrontend(t, backend.URL, []string{"*"})

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, frontURL+"/repro.v1.Service/Method", nil)
	require.NoError(t, err)

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	assert.Equal(t, "plain", string(body))
	assert.Empty(t, resp.Header.Get("x-backend-content-type"))
}

// TestGRPCWebDisallowedOrigin keeps the allowOrigins filtering of the stock configuration: a
// preflight from a configured origin is answered, one from any other origin is not.
func TestGRPCWebDisallowedOrigin(t *testing.T) {
	t.Parallel()

	target := startH2CBackend(t, h2Response{
		headers: [][2]string{
			{":status", "200"},
			{"content-type", "application/grpc"},
			{"grpc-status", "0"},
		},
	})
	frontURL := newGRPCWebFrontend(t, target, []string{"https://traefik.io"})

	preflight := func(origin string) string {
		t.Helper()

		req, err := http.NewRequestWithContext(t.Context(), http.MethodOptions, frontURL+"/repro.v1.Service/Method", nil)
		require.NoError(t, err)
		req.Header.Set("origin", origin)
		req.Header.Set("access-control-request-headers", "x-grpc-web")

		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		t.Cleanup(func() { _ = resp.Body.Close() })

		return resp.Header.Get("access-control-allow-origin")
	}

	assert.Equal(t, "https://traefik.io", preflight("https://traefik.io"))
	assert.Empty(t, preflight("https://evil.example"))
}
