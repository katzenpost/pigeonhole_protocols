// Package git provides client helpers for interacting with the Pigeonhole Git service.
package git

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"github.com/katzenpost/hpqc/bacap"
	"github.com/katzenpost/hpqc/sign"
	"github.com/katzenpost/hpqc/sign/schemes"
	"github.com/katzenpost/katzenpost/pigeonservice/common"
	"github.com/katzenpost/pigeonhole_protocols/go/protocols/stream"
	services "github.com/katzenpost/pigeonhole_protocols/go/services/git"
)

var (
	// ErrBadResponse indicates an unparsable response from the service.
	ErrBadResponse = errors.New("git client: bad response from service")
	// ErrRequestTooBig indicates a request that still exceeds one box after
	// stream offloading.
	ErrRequestTooBig = errors.New("git client: request exceeds a Pigeonhole box")
)

// PushSigner signs authorized push requests with an hpqc signature scheme.
type PushSigner struct {
	Scheme     sign.Scheme
	PrivateKey sign.PrivateKey
}

// NewPushSigner wraps an hpqc signing scheme and private key.
func NewPushSigner(scheme sign.Scheme, sk sign.PrivateKey) *PushSigner {
	return &PushSigner{Scheme: scheme, PrivateKey: sk}
}

// Sign sets the push scheme and signature on req for digest.
func (p *PushSigner) Sign(req *services.Request, digest [32]byte) {
	req.PushKeyScheme = p.Scheme.Name()
	req.PushSignature = p.Scheme.Sign(p.PrivateKey, services.PushAuthMessage(req.Action, req.Service, req.Repo, digest), nil)
}

// PushKeyFile is a JSON key file used by the remote helper and local demo.
// PublicKey is optional for a pure client; PrivateKey is optional for an
// allowlist-only description.
type PushKeyFile struct {
	Scheme     string `json:"scheme"`
	PublicKey  string `json:"public_key,omitempty"`
	PrivateKey string `json:"private_key,omitempty"`
}

// ReadPushKeyFile reads a PushKeyFile JSON document.
func ReadPushKeyFile(path string) (*PushKeyFile, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var k PushKeyFile
	if err := json.Unmarshal(raw, &k); err != nil {
		return nil, fmt.Errorf("git client: invalid push key file: %w", err)
	}
	if k.Scheme == "" {
		return nil, errors.New("git client: push key file missing scheme")
	}
	return &k, nil
}

// PublicKeyBytes decodes the binary public key from the file.
func (k *PushKeyFile) PublicKeyBytes() ([]byte, error) {
	if k.PublicKey == "" {
		return nil, errors.New("git client: push key file has no public_key")
	}
	b, err := base64.StdEncoding.DecodeString(k.PublicKey)
	if err != nil {
		return nil, fmt.Errorf("git client: invalid public_key: %w", err)
	}
	return b, nil
}

// Signer decodes the private key from the file into a PushSigner.
func (k *PushKeyFile) Signer() (*PushSigner, error) {
	if k.PrivateKey == "" {
		return nil, errors.New("git client: push key file has no private_key")
	}
	sch := schemes.ByName(k.Scheme)
	if sch == nil {
		return nil, fmt.Errorf("git client: unknown sign scheme %q", k.Scheme)
	}
	privBytes, err := base64.StdEncoding.DecodeString(k.PrivateKey)
	if err != nil {
		return nil, fmt.Errorf("git client: invalid private_key: %w", err)
	}
	sk, err := sch.UnmarshalBinaryPrivateKey(privBytes)
	if err != nil {
		return nil, fmt.Errorf("git client: invalid private_key: %w", err)
	}
	return NewPushSigner(sch, sk), nil
}

// Client performs Git operations over a Pigeonhole connection.
type Client struct {
	// PH is the Pigeonhole transport used for streamed payloads. It may be nil
	// only for small in-memory connections.
	PH common.Pigeonhole
	// Tuning overrides the stream window/poll settings.
	Tuning *stream.Tuning
	// MaxRequestBytes bounds response payload buffering. Zero means the
	// service default.
	MaxRequestBytes int64
	// MaxResponseBytes bounds response payload buffering. Zero means the
	// service default.
	MaxResponseBytes int64
	// PushSigner signs receive-pack and for-push info-refs requests.
	PushSigner *PushSigner
}

// NewClient creates a client with default size limits.
func NewClient(ph common.Pigeonhole) *Client {
	return &Client{
		PH:               ph,
		MaxRequestBytes:  services.DefaultMaxRequestBytes,
		MaxResponseBytes: services.DefaultMaxResponseBytes,
	}
}

// InfoRefs requests the remote ref advertisement for repo and service
// ("git-upload-pack" or "git-receive-pack").
func (c *Client) InfoRefs(ctx context.Context, conn services.Conn, repo, service string) ([]byte, error) {
	req := &services.Request{
		Action:  services.ActionInfoRefs,
		Repo:    repo,
		Service: service,
	}
	return c.roundtrip(ctx, conn, req, nil, service == "git-receive-pack")
}

// UploadPack executes a stateless upload-pack negotiation against repo.
func (c *Client) UploadPack(ctx context.Context, conn services.Conn, repo string, stdin []byte) ([]byte, error) {
	req := &services.Request{
		Action: services.ActionUploadPack,
		Repo:   repo,
	}
	return c.roundtrip(ctx, conn, req, stdin, false)
}

// ReceivePack executes a stateless receive-pack push operation against repo.
func (c *Client) ReceivePack(ctx context.Context, conn services.Conn, repo string, stdin []byte) ([]byte, error) {
	req := &services.Request{
		Action:  services.ActionReceivePack,
		Repo:    repo,
		Service: "git-receive-pack",
	}
	return c.roundtrip(ctx, conn, req, stdin, true)
}

// Bundle downloads a complete self-contained Git bundle from the service.
func (c *Client) Bundle(ctx context.Context, conn services.Conn, repo, ref string) ([]byte, error) {
	req := &services.Request{
		Action: services.ActionBundle,
		Repo:   repo,
		Ref:    ref,
	}
	return c.roundtrip(ctx, conn, req, nil, false)
}

func (c *Client) roundtrip(ctx context.Context, conn services.Conn, req *services.Request, payload []byte, needsAuth bool) ([]byte, error) {
	if c.MaxRequestBytes <= 0 {
		c.MaxRequestBytes = services.DefaultMaxRequestBytes
	}
	if c.MaxResponseBytes <= 0 {
		c.MaxResponseBytes = services.DefaultMaxResponseBytes
	}
	if int64(len(payload)) > c.MaxRequestBytes {
		return nil, services.ErrRequestTooLarge
	}
	if req.Action == services.ActionReceivePack && req.Service == "" {
		req.Service = "git-receive-pack"
	}
	if len(payload) > 0 {
		req.Payload = payload
	}
	digest := sha256.Sum256(payload)
	if needsAuth && c.PushSigner != nil {
		c.PushSigner.Sign(req, digest)
	}

	raw, err := common.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("git client: failed to marshal request: %w", err)
	}
	if c.PH != nil && len(raw) > c.PH.MaxPlaintext() {
		if len(payload) == 0 {
			return nil, ErrRequestTooBig
		}
		rc, err := stream.Publish(ctx, c.PH, bytes.NewReader(payload), c.Tuning)
		if err != nil {
			return nil, fmt.Errorf("git client: stream publish failed: %w", err)
		}
		capBytes, err := rc.MarshalBinary()
		if err != nil {
			return nil, fmt.Errorf("git client: stream capability failed: %w", err)
		}
		req.Payload = nil
		req.PayloadStream = capBytes
		req.PayloadDigest = digest[:]
		raw, err = common.Marshal(req)
		if err != nil {
			return nil, fmt.Errorf("git client: failed to marshal request: %w", err)
		}
		if len(raw) > c.PH.MaxPlaintext() {
			return nil, ErrRequestTooBig
		}
	}
	if err := conn.Send(ctx, raw); err != nil {
		return nil, err
	}

	rawResp, err := conn.Recv(ctx)
	if err != nil {
		return nil, err
	}
	var resp services.Response
	if err := common.Unmarshal(rawResp, &resp); err != nil {
		return nil, ErrBadResponse
	}
	if resp.Error != "" {
		return nil, errors.New(resp.Error)
	}
	if len(resp.Payload) > 0 && len(resp.PayloadStream) > 0 {
		return nil, ErrBadResponse
	}
	if len(resp.PayloadStream) > 0 {
		if c.PH == nil {
			return nil, errors.New("git client: streamed response requires a Pigeonhole transport")
		}
		rc, err := bacap.ReadCapFromBytes(resp.PayloadStream)
		if err != nil {
			return nil, ErrBadResponse
		}
		var buf bytes.Buffer
		if err := stream.Fetch(ctx, c.PH, rc, &buf, c.MaxResponseBytes, c.Tuning); err != nil {
			return nil, fmt.Errorf("git client: stream fetch failed: %w", err)
		}
		return buf.Bytes(), nil
	}
	return resp.Payload, nil
}
