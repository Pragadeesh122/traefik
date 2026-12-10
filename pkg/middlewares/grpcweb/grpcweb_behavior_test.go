package grpcweb_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestGRPCWebTrailersAreSerializedWhenTheBackendSendsThem pins the behavior the empty frame of
// issue 13842 must not be confused with: when the backend does send trailers, they are framed as
// a gRPC-Web trailer block at the end of the body.
func TestGRPCWebTrailersAreSerializedWhenTheBackendSendsThem(t *testing.T) {
	message := []byte{0x00, 0x00, 0x00, 0x00, 0x05, 'h', 'e', 'l', 'l', 'o'}

	backend := startH2CBackend(t, h2cResponse{
		headers:  [][2]string{{":status", "200"}, {"content-type", grpcFormat}},
		data:     message,
		trailers: [][2]string{{"grpc-status", "0"}, {"grpc-message", "done"}},
	})
	front := newGRPCWebFrontend(t, backend.Target, []string{"*"})

	result := doGRPCWebRequest(t, front, grpcWebBinaryFormat, emptyMessage)

	require.Equal(t, http.StatusOK, result.StatusCode)
	require.Empty(t, result.Header.Get("grpc-status"))

	payload := "grpc-message: done\r\ngrpc-status: 0\r\n"
	want := slices.Concat(message, []byte{0x80, 0x00, 0x00, 0x00, uint8(len(payload))}, []byte(payload))

	assert.Equal(t, string(want), string(result.body))
}

// TestGRPCWebTrailersOnlyKeepsGRPCStatusInTheResponseHeaders pins what a trailers-only response
// must keep: the gRPC status is carried by the response header, which is why an empty trailer
// block in the body carries nothing.
func TestGRPCWebTrailersOnlyKeepsGRPCStatusInTheResponseHeaders(t *testing.T) {
	backend := startH2CBackend(t, h2cResponse{headers: trailersOnlyHeaders})
	front := newGRPCWebFrontend(t, backend.Target, []string{"*"})

	result := doGRPCWebRequest(t, front, grpcWebBinaryFormat, emptyMessage)

	require.Equal(t, http.StatusOK, result.StatusCode)
	assert.Equal(t, grpcWebContentType, result.Header.Get("content-type"))
	assert.Equal(t, "3", result.Header.Get("grpc-status"))
	assert.Equal(t, trailersOnlyMessage, result.Header.Get("grpc-message"))
	assert.Contains(t, result.Header.Get("access-control-expose-headers"), "grpc-status")
}

// TestGRPCWebAllowOriginsFiltersPreflight keeps the allowOrigins of the report's configuration
// effective: only a preflight from an allowed origin is answered.
func TestGRPCWebAllowOriginsFiltersPreflight(t *testing.T) {
	backend := startH2CBackend(t, h2cResponse{headers: trailersOnlyHeaders})
	front := newGRPCWebFrontend(t, backend.Target, []string{"https://traefik.io"})

	assert.Equal(t, "https://traefik.io", preflightOrigin(t, front, "https://traefik.io"))
	assert.Empty(t, preflightOrigin(t, front, "https://evil.example"))
}

func preflightOrigin(t *testing.T, front *httptest.Server, origin string) string {
	t.Helper()

	req, err := http.NewRequest(http.MethodOptions, front.URL+grpcPath, nil)
	require.NoError(t, err)

	req.Header.Set("origin", origin)
	req.Header.Set("access-control-request-headers", "x-grpc-web")

	resp, err := (&http.Client{Timeout: requestTimeout}).Do(req)
	require.NoError(t, err)

	defer resp.Body.Close()

	_, err = io.Copy(io.Discard, resp.Body)
	require.NoError(t, err)

	return resp.Header.Get("access-control-allow-origin")
}

// TestGRPCWebPlainRequestPassesThrough checks that a request which is not a gRPC-Web request
// still reaches the backend through the middleware, untouched.
func TestGRPCWebPlainRequestPassesThrough(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		_, _ = rw.Write([]byte("plain"))
	}))
	t.Cleanup(backend.Close)

	front := newGRPCWebFrontend(t, backend.URL, []string{"*"})

	resp, err := (&http.Client{Timeout: requestTimeout}).Get(front.URL + grpcPath)
	require.NoError(t, err)

	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	assert.Equal(t, "plain", string(body))
	assert.Empty(t, resp.Header.Get("grpc-status"))
	assert.NotContains(t, resp.Header.Get("content-type"), "grpc-web")
}
