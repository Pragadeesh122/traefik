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
	"github.com/traefik/traefik/v3/pkg/proxy/httputil"
	"github.com/traefik/traefik/v3/pkg/server"
	"github.com/traefik/traefik/v3/pkg/server/service"
	"github.com/traefik/traefik/v3/pkg/tcp"
	th "github.com/traefik/traefik/v3/pkg/testhelpers"
	"github.com/traefik/traefik/v3/pkg/tls"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	grpcPath = "/repro.v1.Service/Method"

	grpcFormat              = "application/grpc"
	grpcWebBinaryFormat     = "application/grpc-web+proto"
	grpcWebTextFormat       = "application/grpc-web-text+proto"
	grpcWebContentType      = "application/grpc-web"
	grpcWebTextContentType  = "application/grpc-web-text"
	grpcWebProtoContentType = "application/grpc-web+proto"

	trailersOnlyMessage = "trailers-only response"
	browserOrigin       = "http://localhost:8080"

	requestTimeout = 30 * time.Second
)

// emptyMessage is the body of the reporter's curl call: a zero-length gRPC message.
var emptyMessage = []byte{0x00, 0x00, 0x00, 0x00, 0x00}

// emptyTrailerFrame is the frame reported in issue 13842: a gRPC data frame flagged as a trailer
// (MSB set) and carrying nothing.
var emptyTrailerFrame = []byte{0x80, 0x00, 0x00, 0x00, 0x00}

// trailersOnlyHeaders is the HEADERS frame of a gRPC trailers-only response, as the raw
// node:http2 reproducer of the issue sends it: the gRPC status is in the response header and
// the stream ends with that single frame. There is deliberately no content-length.
var trailersOnlyHeaders = [][2]string{
	{":status", "200"},
	{"content-type", grpcFormat},
	{"grpc-status", "3"},
	{"grpc-message", trailersOnlyMessage},
}

// h2cResponse is the sequence of HTTP/2 frames a backend writes in answer to a request: a
// HEADERS frame, an optional DATA frame carrying the response message, and the trailing HEADERS
// frame carrying the gRPC status. A response with neither data nor trailers is a trailers-only
// response in gRPC terms.
type h2cResponse struct {
	headers  [][2]string
	data     []byte
	trailers [][2]string
}

// h2cBackend is an h2c backend serving a fixed HTTP/2 response and keeping the frames it wrote,
// so that a test can check the shape of the response the middleware had to convert.
type h2cBackend struct {
	// Target is the load-balancer server URL to hand over to Traefik.
	Target string

	mu    sync.Mutex
	conns []*recordedConn
}

func startH2CBackend(t *testing.T, resp h2cResponse) *h2cBackend {
	t.Helper()

	backend := &h2cBackend{}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	backend.Target = "h2c://" + listener.Addr().String()

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}

			recorded := backend.addConn(conn)
			go serveH2C(recorded, resp)
		}
	}()

	t.Cleanup(func() {
		_ = listener.Close()
		backend.close()
	})

	return backend
}

func (b *h2cBackend) addConn(conn net.Conn) *recordedConn {
	b.mu.Lock()
	defer b.mu.Unlock()

	recorded := &recordedConn{Conn: conn}
	b.conns = append(b.conns, recorded)

	return recorded
}

func (b *h2cBackend) close() {
	b.mu.Lock()
	defer b.mu.Unlock()

	for _, conn := range b.conns {
		_ = conn.Close()
	}
}

// responseFrames returns the HTTP/2 frames the backend wrote, in order.
func (b *h2cBackend) responseFrames(t *testing.T) []http2.Frame {
	t.Helper()

	b.mu.Lock()
	defer b.mu.Unlock()

	var frames []http2.Frame
	for _, conn := range b.conns {
		frames = append(frames, conn.frames(t)...)
	}

	return frames
}

// requireTrailersOnly checks the precondition of the report: the backend answered with no DATA
// frame, and with a single HEADERS frame, END_STREAM set, carrying the gRPC status.
func requireTrailersOnly(t *testing.T, backend *h2cBackend) {
	t.Helper()

	require.Eventually(t, func() bool {
		var header, data int
		for _, frame := range backend.responseFrames(t) {
			switch frame.(type) {
			case *http2.MetaHeadersFrame:
				header++
			case *http2.DataFrame:
				data++
			}
		}

		return header == 1 && data == 0
	}, 5*time.Second, 10*time.Millisecond)

	for _, frame := range backend.responseFrames(t) {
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

func serveH2C(conn *recordedConn, resp h2cResponse) {
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(requestTimeout))

	reader := bufio.NewReader(conn)

	preface := make([]byte, len(http2.ClientPreface))
	if _, err := io.ReadFull(reader, preface); err != nil || string(preface) != http2.ClientPreface {
		return
	}

	framer := http2.NewFramer(conn, reader)
	framer.ReadMetaHeaders = hpack.NewDecoder(4096, nil)

	if err := framer.WriteSettings(); err != nil {
		return
	}

	for {
		frame, err := framer.ReadFrame()
		if err != nil {
			return
		}

		switch frame := frame.(type) {
		case *http2.SettingsFrame:
			if !frame.IsAck() {
				if err := framer.WriteSettingsAck(); err != nil {
					return
				}
			}

		case *http2.MetaHeadersFrame:
			if !frame.HeadersEnded() || frame.StreamID == 0 {
				continue
			}

			// The answer is written before the request body is read, which is what makes the
			// response trailers-only.
			if resp.data == nil && resp.trailers == nil {
				if err := writeH2CHeaders(framer, frame.StreamID, resp.headers, true); err != nil {
					return
				}

				continue
			}

			if err := writeH2CHeaders(framer, frame.StreamID, resp.headers, false); err != nil {
				return
			}
			if err := framer.WriteData(frame.StreamID, false, resp.data); err != nil {
				return
			}
			if err := writeH2CHeaders(framer, frame.StreamID, resp.trailers, true); err != nil {
				return
			}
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

// recordedConn is a net.Conn keeping a copy of what it read and of what it wrote.
type recordedConn struct {
	net.Conn

	mu  sync.Mutex
	in  bytes.Buffer
	out bytes.Buffer
}

func (c *recordedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)

	c.mu.Lock()
	c.in.Write(p[:n])
	c.mu.Unlock()

	return n, err
}

func (c *recordedConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)

	c.mu.Lock()
	c.out.Write(p[:n])
	c.mu.Unlock()

	return n, err
}

func (c *recordedConn) snapshot() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()

	return bytes.Clone(c.in.Bytes())
}

func (c *recordedConn) frames(t *testing.T) []http2.Frame {
	t.Helper()

	c.mu.Lock()
	written := bytes.Clone(c.out.Bytes())
	c.mu.Unlock()

	framer := http2.NewFramer(nil, bufio.NewReader(bytes.NewReader(written)))
	framer.ReadMetaHeaders = hpack.NewDecoder(4096, nil)

	var frames []http2.Frame
	for {
		frame, err := framer.ReadFrame()
		if err != nil {
			return frames
		}

		frames = append(frames, frame)
	}
}

// newGRPCWebFrontend wires the configuration of the issue report — a router with the stock
// grpcWeb middleware in front of a load-balanced backend — into the real routing chain, and
// serves it on an HTTP/1.1 entry point, as the reporter's client reaches it.
func newGRPCWebFrontend(t *testing.T, serverURL string, allowOrigins []string) *httptest.Server {
	t.Helper()

	staticConfig := static.Configuration{
		EntryPoints: map[string]*static.EntryPoint{"web": {}},
	}

	dynamicConfig := th.BuildConfiguration(
		th.WithRouters(
			th.WithRouter("repro@file",
				th.WithEntryPoints("web"),
				th.WithServiceName("repro@file"),
				th.WithRule("PathPrefix(`/`)"),
				th.WithRouterMiddlewares("grpc-web@file")),
		),
		th.WithMiddlewares(
			th.WithMiddleware("grpc-web@file", func(m *dynamic.Middleware) {
				m.GrpcWeb = &dynamic.GrpcWeb{AllowOrigins: allowOrigins}
			}),
		),
		th.WithServices(
			th.WithService("repro@file",
				th.WithServiceServersLoadBalancer(th.WithServers(th.WithServer(serverURL)))),
		),
	)

	transportManager := service.NewTransportManager(nil, false)
	transportManager.Update(map[string]*dynamic.ServersTransport{"default@internal": {}})

	proxyBuilder := httputil.NewProxyBuilder(transportManager, nil)
	managerFactory := service.NewManagerFactory(staticConfig, nil, nil, transportManager, proxyBuilder, nil, nil)

	dialerManager := tcp.NewDialerManager(nil)
	dialerManager.Update(map[string]*dynamic.TCPServersTransport{"default@internal": {}})

	factory, err := server.NewRouterFactory(staticConfig, managerFactory, tls.NewManager(nil), nil, nil, dialerManager)
	require.NoError(t, err)

	entryPointsHandlers, _ := factory.CreateRouters(runtime.NewConfig(dynamic.Configuration{HTTP: dynamicConfig}))
	require.Contains(t, entryPointsHandlers, "web")

	front := httptest.NewServer(entryPointsHandlers["web"].GetHTTPHandler())
	t.Cleanup(front.Close)

	return front
}

// grpcWebResult is the answer of the Traefik entry point to a gRPC-Web request.
type grpcWebResult struct {
	*http.Response

	body []byte
	wire []byte
}

// doGRPCWebRequest posts a gRPC-Web request to the entry point over HTTP/1.1, the way the
// reporter's curl command does, and returns the response, its body and the raw bytes read from
// the connection.
func doGRPCWebRequest(t *testing.T, front *httptest.Server, contentType string, body []byte) grpcWebResult {
	t.Helper()

	req, err := http.NewRequest(http.MethodPost, "http://"+front.Listener.Addr().String()+grpcPath, bytes.NewReader(body))
	require.NoError(t, err)

	req.Header.Set("content-type", contentType)
	req.Header.Set("x-grpc-web", "1")
	req.Header.Set("origin", browserOrigin)

	conn, err := net.Dial("tcp", front.Listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	require.NoError(t, conn.SetDeadline(time.Now().Add(requestTimeout)))
	require.NoError(t, req.Write(conn))

	recorded := &recordedConn{Conn: conn}

	resp, err := http.ReadResponse(bufio.NewReader(recorded), req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })

	payload, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return grpcWebResult{Response: resp, body: payload, wire: recorded.snapshot()}
}

// base64Message encodes a gRPC message the way a grpc-web-text client does.
func base64Message(t *testing.T, message []byte) []byte {
	t.Helper()

	encoded := make([]byte, base64.StdEncoding.EncodedLen(len(message)))
	base64.StdEncoding.Encode(encoded, message)

	return encoded
}

// decodeGRPCWebText decodes the body of a grpc-web-text response.
func decodeGRPCWebText(t *testing.T, body []byte) []byte {
	t.Helper()

	decoded, err := io.ReadAll(base64.NewDecoder(base64.StdEncoding, bytes.NewReader(body)))
	require.NoError(t, err)

	return decoded
}

// TestGRPCWebTrailersOnlyBinaryResponseHasNoBody is the raw node:http2 reproducer of issue
// 13842: a gRPC-Web client over HTTP/1.1 reaches a backend which rejects the call before sending
// any message, i.e. with a single HEADERS frame carrying grpc-status and END_STREAM. Per
// PROTOCOL-WEB the status travels in the response header, so the response must be headers only.
func TestGRPCWebTrailersOnlyBinaryResponseHasNoBody(t *testing.T) {
	backend := startH2CBackend(t, h2cResponse{headers: trailersOnlyHeaders})
	front := newGRPCWebFrontend(t, backend.Target, []string{"*"})

	result := doGRPCWebRequest(t, front, grpcWebBinaryFormat, emptyMessage)

	requireTrailersOnly(t, backend)

	require.Equal(t, http.StatusOK, result.StatusCode)
	require.Equal(t, grpcWebContentType, result.Header.Get("content-type"))
	require.Equal(t, "3", result.Header.Get("grpc-status"))
	require.Equal(t, trailersOnlyMessage, result.Header.Get("grpc-message"))

	assert.NotContains(t, string(result.wire), string(emptyTrailerFrame))
	assert.Empty(t, result.body)
}

// TestGRPCWebTrailersOnlyTextResponseHasNoBody is the grpc-web-text flavor of the same
// trailers-only response, where the appended frame is base64 encoded.
func TestGRPCWebTrailersOnlyTextResponseHasNoBody(t *testing.T) {
	backend := startH2CBackend(t, h2cResponse{headers: trailersOnlyHeaders})
	front := newGRPCWebFrontend(t, backend.Target, []string{"*"})

	result := doGRPCWebRequest(t, front, grpcWebTextFormat, base64Message(t, emptyMessage))

	requireTrailersOnly(t, backend)

	require.Equal(t, http.StatusOK, result.StatusCode)
	require.Equal(t, grpcWebTextContentType, result.Header.Get("content-type"))
	require.Equal(t, "3", result.Header.Get("grpc-status"))
	require.Equal(t, trailersOnlyMessage, result.Header.Get("grpc-message"))

	assert.Empty(t, decodeGRPCWebText(t, result.body))
}

// TestGRPCWebTrailersOnlyFromGRPCBackendHasNoBody is the setup of the issue body: a stock grpcWeb
// middleware in front of a gRPC backend which rejects the RPC with INVALID_ARGUMENT before
// sending any message.
func TestGRPCWebTrailersOnlyFromGRPCBackendHasNoBody(t *testing.T) {
	backend := startGRPCBackend(t)
	front := newGRPCWebFrontend(t, backend.Target, []string{"*"})

	result := doGRPCWebRequest(t, front, grpcWebBinaryFormat, emptyMessage)

	requireTrailersOnly(t, backend)

	require.Equal(t, http.StatusOK, result.StatusCode)
	require.Equal(t, grpcWebProtoContentType, result.Header.Get("content-type"))
	require.Equal(t, "3", result.Header.Get("grpc-status"))
	require.Equal(t, trailersOnlyMessage, result.Header.Get("grpc-message"))

	assert.Empty(t, result.body)
}

// startGRPCBackend runs a gRPC server rejecting every call before sending any message, which is
// what makes its answer a trailers-only response.
func startGRPCBackend(t *testing.T) *h2cBackend {
	t.Helper()

	backend := &h2cBackend{}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	backend.Target = "h2c://" + listener.Addr().String()

	grpcServer := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, _ grpc.ServerStream) error {
		return status.Error(codes.InvalidArgument, trailersOnlyMessage)
	}))

	go func() {
		_ = grpcServer.Serve(&recordingListener{Listener: listener, backend: backend})
	}()

	t.Cleanup(func() {
		grpcServer.Stop()
		_ = listener.Close()
		backend.close()
	})

	return backend
}

// recordingListener wraps the accepted connections of a backend so that the frames it writes are
// recorded.
type recordingListener struct {
	net.Listener

	backend *h2cBackend
}

func (l *recordingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}

	return l.backend.addConn(conn), nil
}
