package grpcweb

import (
	"bytes"
	"encoding/base64"
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// successResponse is a normal (non trailers-only) gRPC response: a HEADERS frame with the
// content-type, a DATA frame carrying one message, and HTTP/2 trailers carrying grpc-status.
func successResponse(message []byte) h2cResponse {
	return h2cResponse{
		headers:  [][2]string{{"content-type", "application/grpc"}, {"trailer", "grpc-status, grpc-message"}},
		body:     message,
		trailers: [][2]string{{"grpc-status", "0"}, {"grpc-message", "ok"}},
	}
}

// TestSuccessKeepsTrailerFrame guards the behavior a fix must preserve: when the backend
// really does send trailers, the gRPC-Web trailer frame must still be emitted and must
// carry them.
func TestSuccessKeepsTrailerFrame(t *testing.T) {
	backend := startH2CBackend(t, successResponse(grpcMessageFrame))
	front := grpcWebFront(t, reverseProxyTo(backend))

	resp, body := postGRPCWeb(t, front, "application/grpc-web+proto", []byte{0, 0, 0, 0, 0})

	require.Equal(t, "application/grpc-web", resp.Header.Get("Content-Type"))
	assert.True(t, bytes.Contains(body, grpcMessageFrame), "message frame must be forwarded, body=%x", body)

	trailerIdx := bytes.IndexByte(body, 1<<7)
	require.NotEqual(t, -1, trailerIdx, "expected a gRPC-Web trailer frame, body=%x", body)
	trailer := body[trailerIdx:]
	assert.Greater(t, len(trailer), len(emptyGrpcWebFrame), "trailer frame must carry the trailers, body=%x", body)
	assert.Contains(t, string(trailer), "grpc-status: 0")
}

// TestTextSuccessKeepsTrailerFrame is the base64 (grpc-web-text) counterpart: the trailer
// frame survives the base64 encoding when real trailers are present.
func TestTextSuccessKeepsTrailerFrame(t *testing.T) {
	backend := startH2CBackend(t, successResponse(grpcMessageFrame))
	front := grpcWebFront(t, reverseProxyTo(backend))

	resp, body := postGRPCWeb(t, front, "application/grpc-web-text+proto", []byte(base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 0, 0})))

	require.Equal(t, "application/grpc-web-text", resp.Header.Get("Content-Type"))

	decoded, err := base64.StdEncoding.DecodeString(string(bytes.TrimSpace(body)))
	require.NoError(t, err)

	assert.True(t, bytes.Contains(decoded, grpcMessageFrame), "message frame must be forwarded, decoded=%x", decoded)

	trailerIdx := bytes.IndexByte(decoded, 1<<7)
	require.NotEqual(t, -1, trailerIdx, "expected a gRPC-Web trailer frame, decoded=%x", decoded)
	assert.Contains(t, string(decoded[trailerIdx:]), "grpc-status: 0")
}

// TestRequestIsConvertedToGRPC guards the request direction: a gRPC-Web request is still
// rewritten into a plain gRPC request for the h2c backend.
func TestRequestIsConvertedToGRPC(t *testing.T) {
	var gotContentType string
	var gotBody []byte

	backend := startGoH2CBackend(t, func(w http.ResponseWriter, r *http.Request) {
		gotContentType = r.Header.Get("Content-Type")
		gotBody, _ = io.ReadAll(r.Body)

		w.Header().Set("content-type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(grpcMessageFrame)
		http.NewResponseController(w).Flush()
		w.Header().Set("Grpc-Status", "0")
	})

	front := grpcWebFront(t, reverseProxyTo(backend))

	_, body := postGRPCWeb(t, front, "application/grpc-web+proto", []byte{0, 0, 0, 0, 0})

	assert.Equal(t, "application/grpc+proto", gotContentType)
	assert.Equal(t, []byte{0, 0, 0, 0, 0}, gotBody)
	assert.True(t, bytes.Contains(body, grpcMessageFrame), "message frame must be forwarded, body=%x", body)
}

// TestTrailersOnlyKeepsStatusHeaders guards that a fix removes only the empty body frame:
// the grpc-status / grpc-message must keep surfacing as response headers.
func TestTrailersOnlyKeepsStatusHeaders(t *testing.T) {
	backend := startH2CBackend(t, h2cResponse{
		headers: [][2]string{
			{"content-type", "application/grpc"},
			{"grpc-status", "3"},
			{"grpc-message", "trailers-only response"},
		},
	})
	front := grpcWebFront(t, reverseProxyTo(backend))

	resp, _ := postGRPCWeb(t, front, "application/grpc-web+proto", []byte{0, 0, 0, 0, 0})

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "application/grpc-web", resp.Header.Get("Content-Type"))
	assert.Equal(t, "3", resp.Header.Get("Grpc-Status"))
	assert.Equal(t, "trailers-only response", resp.Header.Get("Grpc-Message"))
}
