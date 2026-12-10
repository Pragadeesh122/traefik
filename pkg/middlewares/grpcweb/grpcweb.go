package grpcweb

import (
	"bytes"
	"context"
	"net/http"
	"strings"

	"github.com/traefik/grpc-web/go/grpcweb"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	"github.com/traefik/traefik/v3/pkg/middlewares"
)

const typeName = "GRPCWeb"

// emptyGRPCTrailerFrame is the zero-length gRPC-Web trailer frame the wrapped dependency
// appends unconditionally in copyTrailersToPayload, even when there is nothing to serialise.
// On a trailers-only response (gRPC status already carried in the initial HEADERS frame) the
// trailing header set is empty, so this frame becomes a spurious 5-byte body. Fixed upstream
// in traefik/grpc-web#4; until that release lands we drop the frame here.
var emptyGRPCTrailerFrame = []byte{1 << 7, 0, 0, 0, 0}

// emptyGRPCTrailerFrameText is that same frame after the dependency base64-encodes the payload
// for the application/grpc-web-text wire format.
var emptyGRPCTrailerFrameText = []byte("gAAAAAA=")

// New builds a new gRPC web request converter.
func New(ctx context.Context, next http.Handler, config dynamic.GrpcWeb, name string) http.Handler {
	middlewares.GetLogger(ctx, name, typeName).Debug().Msg("Creating middleware")

	handler := grpcweb.WrapHandler(next, grpcweb.WithCorsForRegisteredEndpointsOnly(false), grpcweb.WithOriginFunc(func(origin string) bool {
		for _, originCfg := range config.AllowOrigins {
			if originCfg == "*" || originCfg == origin {
				return true
			}
		}
		return false
	}))

	return &grpcWebHandler{server: handler}
}

type grpcWebHandler struct {
	server *grpcweb.WrappedGrpcServer
}

func (h *grpcWebHandler) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	if !h.server.IsGrpcWebRequest(req) {
		h.server.ServeHTTP(rw, req)
		return
	}

	suppressor := &trailerFrameSuppressor{ResponseWriter: rw, emptyFrame: emptyGRPCTrailerFrame}
	if strings.HasPrefix(req.Header.Get("Content-Type"), "application/grpc-web-text") {
		suppressor.emptyFrame = emptyGRPCTrailerFrameText
	}

	h.server.ServeHTTP(suppressor, req)
	suppressor.finish()
}

// trailerFrameSuppressor withholds the empty trailer frame the dependency appends to
// trailers-only gRPC-Web responses. Body bytes are forwarded as soon as they can no longer
// be that frame, so normal responses stream through untouched and nothing is buffered
// beyond the few bytes needed to disambiguate. It implements Unwrap so http.ResponseController
// still reaches the real writer for flush, hijack and deadlines.
type trailerFrameSuppressor struct {
	http.ResponseWriter

	emptyFrame []byte
	pending    []byte
	committed  bool
}

func (w *trailerFrameSuppressor) Write(p []byte) (int, error) {
	if w.committed {
		return w.ResponseWriter.Write(p)
	}

	w.pending = append(w.pending, p...)
	if bytes.HasPrefix(w.emptyFrame, w.pending) {
		// Still possibly the empty frame: hold it back until the outcome is certain.
		return len(p), nil
	}

	// Real payload diverged from the empty frame: flush what was held and stop intercepting.
	if _, err := w.ResponseWriter.Write(w.pending); err != nil {
		return 0, err
	}
	w.committed = true
	w.pending = nil
	return len(p), nil
}

func (w *trailerFrameSuppressor) finish() {
	if w.committed {
		return
	}

	// The whole body was exactly the empty trailer frame: drop it. Anything shorter (a real,
	// if truncated, payload) is handed to the client as is.
	if bytes.Equal(w.pending, w.emptyFrame) {
		return
	}
	_, _ = w.ResponseWriter.Write(w.pending)
}

func (w *trailerFrameSuppressor) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}
