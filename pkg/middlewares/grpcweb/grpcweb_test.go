package grpcweb

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
	"golang.org/x/net/http2/hpack"
)

// emptyGrpcWebFrame is a gRPC-Web message frame with the trailer flag set (MSB) and a
// zero-length payload: 1<<7 followed by a big-endian uint32 length of 0.
var emptyGrpcWebFrame = []byte{1 << 7, 0, 0, 0, 0}

// grpcMessageFrame is a gRPC-Web message frame (flag 0x00) carrying the single payload
// byte 0x2a.
var grpcMessageFrame = []byte{0, 0, 0, 0, 1, 0x2a}

// newH2CTransport mirrors the unencrypted-HTTP/2 transport Traefik builds for
// h2c:// backends (see pkg/server/service/smart_roundtripper.go).
func newH2CTransport() *http.Transport {
	tr := &http.Transport{Protocols: new(http.Protocols), DisableCompression: true}
	tr.Protocols.SetUnencryptedHTTP2(true)
	return tr
}

// reverseProxyTo wires an httputil.ReverseProxy to an h2c backend, the way a
// loadBalancer service forwards to a single h2c server.
func reverseProxyTo(addr string) http.Handler {
	target := &url.URL{Scheme: "http", Host: addr}
	return &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = target.Scheme
			pr.Out.URL.Host = target.Host
		},
		Transport:     newH2CTransport(),
		FlushInterval: -1,
	}
}

// grpcWebFront runs the middleware in front of the reverse proxy over a real HTTP/1.1
// server and hands back a client bound to it.
func grpcWebFront(t *testing.T, next http.Handler) *httptest.Server {
	t.Helper()

	handler := New(context.Background(), next, dynamic.GrpcWeb{AllowOrigins: []string{"*"}}, "grpcweb")
	front := httptest.NewServer(handler)
	t.Cleanup(front.Close)

	return front
}

func postGRPCWeb(t *testing.T, front *httptest.Server, contentType string, body []byte) (*http.Response, []byte) {
	t.Helper()

	req, err := http.NewRequest(http.MethodPost, front.URL+"/repro.v1.Service/Method", bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("content-type", contentType)

	resp, err := front.Client().Do(req)
	require.NoError(t, err)

	t.Cleanup(func() { _ = resp.Body.Close() })

	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp, data
}

type h2cResponse struct {
	headers  [][2]string
	body     []byte
	trailers [][2]string
}

// startH2CBackend serves h2c connections and replies to the first complete request with
// the scripted response. When neither body nor trailers is set the response is a true
// "trailers-only" response: a single HEADERS frame with END_STREAM, no DATA, no HTTP/2
// trailers and no content-length, exactly like the raw node:http2 reproducer in the issue.
func startH2CBackend(t *testing.T, resp h2cResponse) string {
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
			go serveH2C(conn, resp)
		}
	}()

	return ln.Addr().String()
}

func serveH2C(conn net.Conn, resp h2cResponse) {
	defer conn.Close()

	br := bufio.NewReader(conn)
	bw := bufio.NewWriter(conn)
	fr := http2.NewFramer(bw, br)

	if _, err := io.ReadFull(br, make([]byte, len(http2.ClientPreface))); err != nil {
		return
	}

	if err := fr.WriteSettings(); err != nil {
		return
	}
	_ = bw.Flush()

	streamID, ok := awaitRequestEnd(fr, bw)
	if !ok {
		return
	}

	endStream := resp.body == nil && resp.trailers == nil
	if err := writeH2CHeaders(fr, bw, streamID, resp.headers, endStream, true); err != nil {
		return
	}

	if resp.body != nil {
		if err := fr.WriteData(streamID, resp.trailers == nil, resp.body); err != nil {
			return
		}
	}

	if resp.trailers != nil {
		if err := writeH2CHeaders(fr, bw, streamID, resp.trailers, true, false); err != nil {
			return
		}
	}

	_ = bw.Flush()
}

func awaitRequestEnd(fr *http2.Framer, bw *bufio.Writer) (uint32, bool) {
	var streamID uint32
	for {
		f, err := fr.ReadFrame()
		if err != nil {
			return 0, false
		}

		switch frame := f.(type) {
		case *http2.SettingsFrame:
			if !frame.IsAck() {
				_ = fr.WriteSettingsAck()
				_ = bw.Flush()
			}
		case *http2.HeadersFrame:
			if streamID == 0 {
				streamID = frame.StreamID
			}
			if frame.StreamEnded() {
				return streamID, true
			}
		case *http2.DataFrame:
			if frame.StreamEnded() {
				return frame.StreamID, true
			}
		case *http2.PingFrame:
			_ = fr.WritePing(true, frame.Data)
			_ = bw.Flush()
		}
	}
}

func writeH2CHeaders(fr *http2.Framer, bw *bufio.Writer, streamID uint32, headers [][2]string, endStream, withStatus bool) error {
	var block bytes.Buffer
	enc := hpack.NewEncoder(&block)
	if withStatus {
		_ = enc.WriteField(hpack.HeaderField{Name: ":status", Value: "200"})
	}
	for _, h := range headers {
		_ = enc.WriteField(hpack.HeaderField{Name: h[0], Value: h[1]})
	}

	return fr.WriteHeaders(http2.HeadersFrameParam{
		StreamID:      streamID,
		BlockFragment: block.Bytes(),
		EndStream:     endStream,
		EndHeaders:    true,
	})
}

// startGoH2CBackend runs a regular Go net/http backend over h2c.
func startGoH2CBackend(t *testing.T, handler http.HandlerFunc) string {
	t.Helper()

	srv := httptest.NewUnstartedServer(h2c.NewHandler(handler, &http2.Server{}))
	srv.Start()
	t.Cleanup(srv.Close)

	return srv.Listener.Addr().String()
}

// TestTrailersOnlyBinaryNoEmptyTrailerFrame covers the reporter's exact setup: a gRPC
// backend that rejects the RPC with a trailers-only response, proxied over h2c behind the
// grpcWeb middleware, reached by an HTTP/1.1 gRPC-Web client. The gRPC-Web spec says a
// trailers-only response carries no message in the body, so no trailer frame may be
// emitted.
func TestTrailersOnlyBinaryNoEmptyTrailerFrame(t *testing.T) {
	backend := startH2CBackend(t, h2cResponse{
		headers: [][2]string{
			{"content-type", "application/grpc"},
			{"grpc-status", "3"},
			{"grpc-message", "trailers-only response"},
		},
	})

	front := grpcWebFront(t, reverseProxyTo(backend))

	resp, body := postGRPCWeb(t, front, "application/grpc-web+proto", []byte{0, 0, 0, 0, 0})

	// The middleware must have converted the response (grpc-status surfaced as a header).
	assert.Equal(t, "application/grpc-web", resp.Header.Get("Content-Type"))
	assert.Equal(t, "3", resp.Header.Get("Grpc-Status"))
	assert.Equal(t, "trailers-only response", resp.Header.Get("Grpc-Message"))

	// A trailers-only response must carry no body at all.
	assert.Empty(t, body, "grpcWeb appended the empty trailer frame %x to a trailers-only response", emptyGrpcWebFrame)
}

// TestTrailersOnlyTextNoEmptyTrailerFrame is the base64 (grpc-web-text) variant of the
// same setup reported in the linked grpc-web regression.
func TestTrailersOnlyTextNoEmptyTrailerFrame(t *testing.T) {
	backend := startH2CBackend(t, h2cResponse{
		headers: [][2]string{
			{"content-type", "application/grpc"},
			{"grpc-status", "3"},
			{"grpc-message", "trailers-only response"},
		},
	})

	front := grpcWebFront(t, reverseProxyTo(backend))

	resp, body := postGRPCWeb(t, front, "application/grpc-web-text+proto", []byte(base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 0, 0})))

	assert.Equal(t, "application/grpc-web-text", resp.Header.Get("Content-Type"))
	assert.Equal(t, "3", resp.Header.Get("Grpc-Status"))

	decoded, err := base64.StdEncoding.DecodeString(string(bytes.TrimSpace(body)))
	require.NoError(t, err)

	assert.Empty(t, decoded, "grpcWeb appended the empty trailer frame %x to a trailers-only response", emptyGrpcWebFrame)
}
