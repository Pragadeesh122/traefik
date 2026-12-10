package grpcweb

import (
	"bytes"
	"context"
	"encoding/base64"
	"net/http"
	"strings"

	"github.com/traefik/grpc-web/go/grpcweb"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	"github.com/traefik/traefik/v3/pkg/middlewares"
)

const typeName = "GRPCWeb"

// grpcWebTextPrefix identifies the gRPC-Web transports whose response body is base64 encoded.
const grpcWebTextPrefix = "application/grpc-web-text"

// emptyTrailerFrame is the gRPC-Web trailer block the wrapped library appends to every response
// whose trailing headers are all already in the response header — the trailers-only case of
// issue 13842. Its flag byte marks a trailer (1 << 7) and its length is zero, so it carries
// nothing; PROTOCOL-WEB makes it non-conformant, and Envoy and grpcwebproxy do not send it.
var emptyTrailerFrame = []byte{0x80, 0x00, 0x00, 0x00, 0x00}

const (
	// maxFrameHeaderSize is the size of a gRPC-Web frame header, the shortest frame that can
	// end the stream and therefore the smallest tail that has to be inspected.
	maxFrameHeaderSize = 5

	// tailHoldSize bounds how many bytes of the response are held back to inspect that tail. For
	// a base64 encoded response it is counted in encoded characters, which is why it is a
	// multiple of base64DecodedGroupSize.
	tailHoldSize = 16

	// base64DecodedGroupSize is the number of characters a base64 group holds. Only complete
	// groups, and only groups aligned on the start of the stream, can be decoded on their own.
	base64DecodedGroupSize = 4
)

// New builds a new gRPC web request converter.
func New(ctx context.Context, next http.Handler, config dynamic.GrpcWeb, name string) http.Handler {
	middlewares.GetLogger(ctx, name, typeName).Debug().Msg("Creating middleware")

	wrapped := grpcweb.WrapHandler(next, grpcweb.WithCorsForRegisteredEndpointsOnly(false), grpcweb.WithOriginFunc(func(origin string) bool {
		for _, originCfg := range config.AllowOrigins {
			if originCfg == "*" || originCfg == origin {
				return true
			}
		}
		return false
	}))

	return http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		// Only a converted gRPC-Web request gets a framed body; everything the wrapper forwards
		// untouched, and everything it answers itself, must reach the client unfiltered.
		if !wrapped.IsGrpcWebRequest(req) {
			wrapped.ServeHTTP(rw, req)
			return
		}

		filter := newTrailerFrameFilter(rw, isGRPCWebText(req))
		wrapped.ServeHTTP(filter, req)
		filter.finish()
	})
}

func isGRPCWebText(req *http.Request) bool {
	return strings.HasPrefix(req.Header.Get("Content-Type"), grpcWebTextPrefix)
}

// trailerFrameFilter lets the gRPC-Web body produced by the wrapped library through, except for
// the empty trailer block it appends even when there is nothing left to serialize.
type trailerFrameFilter struct {
	rw     http.ResponseWriter
	base64 bool

	// tail holds back the end of the response, which is the only place the empty trailer block
	// can appear; everything before it is forwarded as it is produced, so streaming is preserved.
	tail []byte

	err error
}

func newTrailerFrameFilter(rw http.ResponseWriter, base64 bool) *trailerFrameFilter {
	return &trailerFrameFilter{rw: rw, base64: base64}
}

func (f *trailerFrameFilter) Header() http.Header {
	return f.rw.Header()
}

func (f *trailerFrameFilter) WriteHeader(statusCode int) {
	f.rw.WriteHeader(statusCode)
}

func (f *trailerFrameFilter) Unwrap() http.ResponseWriter {
	return f.rw
}

func (f *trailerFrameFilter) Write(p []byte) (int, error) {
	if f.err != nil {
		return 0, f.err
	}

	f.tail = append(f.tail, p...)

	hold := maxFrameHeaderSize
	if f.base64 {
		hold = tailHoldSize
	}

	n := len(f.tail) - hold
	if f.base64 {
		// Forward whole base64 groups only, so that what has been written stays decodable and
		// what is held back still starts on a group boundary.
		n -= n % base64DecodedGroupSize
	}

	if n > 0 {
		if err := f.write(f.tail[:n]); err != nil {
			return 0, err
		}

		f.tail = f.tail[n:]
	}

	return len(p), nil
}

func (f *trailerFrameFilter) write(p []byte) error {
	if len(p) == 0 {
		return nil
	}

	_, err := f.rw.Write(p)
	if err != nil {
		f.err = err
	}

	return err
}

// finish releases the held back tail, dropping it when it is the empty trailer block. The
// library writes that block when the handler has returned, so this is the only point where the
// end of the stream is known.
func (f *trailerFrameFilter) finish() {
	tail := f.tail
	f.tail = nil

	if f.base64 {
		tail = f.stripBase64Trailer(tail)
	} else if bytes.HasSuffix(tail, emptyTrailerFrame) {
		tail = tail[:len(tail)-len(emptyTrailerFrame)]
	}

	_ = f.write(tail)
}

// stripBase64Trailer drops the trailing empty trailer block of a base64 encoded body. The block
// is not necessarily aligned on a base64 group, so the held back characters are decoded, filtered
// and re-encoded to keep the body a valid base64 stream.
func (f *trailerFrameFilter) stripBase64Trailer(tail []byte) []byte {
	if len(tail)%base64DecodedGroupSize != 0 {
		// The library did not complete the stream; nothing can be told about its end.
		return tail
	}

	decoded, err := base64.StdEncoding.DecodeString(string(tail))
	if err != nil || !bytes.HasSuffix(decoded, emptyTrailerFrame) {
		return tail
	}

	kept := make([]byte, base64.StdEncoding.EncodedLen(len(decoded)-len(emptyTrailerFrame)))
	base64.StdEncoding.Encode(kept, decoded[:len(decoded)-len(emptyTrailerFrame)])

	return kept
}
