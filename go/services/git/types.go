// Package git implements a Git service and protocol over Pigeonhole.
// It allows cloning, fetching, pushing, and bundle transfers of Git repositories
// over the Katzenpost Pigeonhole dead-drop mixnet architecture.
package git

import (
	"context"
	"errors"
)

// Common error definitions.
var (
	ErrInvalidRepoName  = errors.New("git: invalid or unsafe repository name")
	ErrRepoNotFound     = errors.New("git: repository not found")
	ErrUnsupportedCmd   = errors.New("git: unsupported command or action")
	ErrUnsupportedSvc   = errors.New("git: unsupported service")
	ErrMalformedRequest = errors.New("git: malformed request")
	ErrInvalidRef       = errors.New("git: invalid ref")
	ErrReadOnly         = errors.New("git: service is read-only")
	ErrUnauthorized     = errors.New("git: push not authorized")
	ErrRequestTooLarge  = errors.New("git: request exceeds size limit")
	ErrResponseTooLarge = errors.New("git: response exceeds size limit")
	ErrOperationFailed  = errors.New("git: repository operation failed")
)

// Action identifies the requested Git operation.
type Action string

const (
	// ActionInfoRefs requests ref advertisement (stateless RPC).
	ActionInfoRefs Action = "info-refs"

	// ActionUploadPack performs stateless packfile negotiation (clone/fetch).
	ActionUploadPack Action = "upload-pack"

	// ActionReceivePack performs stateless ref update and packfile ingestion (push).
	ActionReceivePack Action = "receive-pack"

	// ActionBundle creates and returns a standalone self-contained Git bundle.
	ActionBundle Action = "bundle"
)

// Request defines a Git operation request sent over Pigeonhole.
// Payloads larger than one Pigeonhole box are published to a separate stream
// and referenced by PayloadStream, the serialized bacap.ReadCap. PayloadDigest
// is the SHA-256 of the payload and must accompany a streamed payload.
type Request struct {
	Action        Action `cbor:"action"`
	Repo          string `cbor:"repo"`
	Service       string `cbor:"service,omitempty"` // "git-upload-pack" or "git-receive-pack"
	Payload       []byte `cbor:"payload,omitempty"` // Stdin / negotiation data
	PayloadStream []byte `cbor:"payload_stream,omitempty"`
	PayloadDigest []byte `cbor:"payload_digest,omitempty"`
	Ref           string `cbor:"ref,omitempty"` // Specific ref or empty for --all
	PushKeyScheme string `cbor:"push_key_scheme,omitempty"`
	PushSignature []byte `cbor:"push_signature,omitempty"`
}

// Response defines the server's reply to a Git request. Payloads larger than
// one Pigeonhole box are published to a separate stream and referenced by
// PayloadStream, the serialized bacap.ReadCap.
type Response struct {
	Payload       []byte `cbor:"payload,omitempty"`
	PayloadStream []byte `cbor:"payload_stream,omitempty"`
	Error         string `cbor:"error,omitempty"`
}

// Conn represents one end of a Pigeonhole connection or session.
type Conn interface {
	Recv(ctx context.Context) ([]byte, error)
	Send(ctx context.Context, msg []byte) error
}
