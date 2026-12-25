// Package git implements the server side of the Pigeonhole Git service.
package git

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/katzenpost/hpqc/bacap"
	"github.com/katzenpost/hpqc/sign"
	"github.com/katzenpost/hpqc/sign/schemes"
	"github.com/katzenpost/katzenpost/pigeonservice/common"

	"github.com/katzenpost/pigeonhole_protocols/go/protocols/stream"
)

// Default limits applied when the corresponding Config value is zero.
const (
	DefaultMaxRequestBytes  int64 = 16 << 20
	DefaultMaxResponseBytes int64 = 64 << 20
	DefaultMaxBundleBytes   int64 = 64 << 20
)

// PushKey is a public key authorized to sign push requests.
type PushKey struct {
	// Scheme is an hpqc sign scheme name, for example "Ed25519".
	Scheme string
	// PublicKey is the binary marshaled public key for Scheme.
	PublicKey []byte
}

// Config configures a Git service Server.
type Config struct {
	// ReposDir is the directory holding bare Git repositories or working trees.
	ReposDir string
	// Pigeonhole is used to publish and fetch streams larger than one box.
	// It may be nil for small in-memory test connections only.
	Pigeonhole common.Pigeonhole
	// AllowPush enables receive-pack. It is false by default, making the
	// service read-only.
	AllowPush bool
	// PushKeys is the allowlist of signing keys accepted for pushes.
	PushKeys []PushKey
	// MaxRequestBytes bounds a request payload. Zero means DefaultMaxRequestBytes.
	MaxRequestBytes int64
	// MaxResponseBytes bounds an ordinary response. Zero means DefaultMaxResponseBytes.
	MaxResponseBytes int64
	// MaxBundleBytes bounds a bundle response. Zero means DefaultMaxBundleBytes.
	MaxBundleBytes int64
	// StreamTuning overrides the stream window/poll settings (mainly for tests).
	StreamTuning *stream.Tuning
}

// Server serves Git repositories over Pigeonhole.
type Server struct {
	reposDir     string
	realReposDir string
	ph           common.Pigeonhole
	allowPush    bool
	pushKeys     map[string][]sign.PublicKey
	schemes      map[string]sign.Scheme
	maxRequest   int64
	maxResponse  int64
	maxBundle    int64
	tuning       *stream.Tuning
}

// NewServer creates a read-only Git server rooted at reposDir.
func NewServer(reposDir string) (*Server, error) {
	return NewServerWithConfig(Config{ReposDir: reposDir})
}

// NewServerWithConfig creates a Git server with explicit options.
func NewServerWithConfig(cfg Config) (*Server, error) {
	abs, err := filepath.Abs(cfg.ReposDir)
	if err != nil {
		return nil, fmt.Errorf("git: invalid repos directory: %w", err)
	}
	info, err := os.Stat(abs)
	if err != nil {
		return nil, fmt.Errorf("git: repos directory error: %w", err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("git: %s is not a directory", abs)
	}
	real, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return nil, fmt.Errorf("git: repos directory error: %w", err)
	}

	s := &Server{
		reposDir:     abs,
		realReposDir: real,
		ph:           cfg.Pigeonhole,
		allowPush:    cfg.AllowPush,
		pushKeys:     make(map[string][]sign.PublicKey),
		schemes:      make(map[string]sign.Scheme),
		maxRequest:   cfg.MaxRequestBytes,
		maxResponse:  cfg.MaxResponseBytes,
		maxBundle:    cfg.MaxBundleBytes,
		tuning:       cfg.StreamTuning,
	}
	if s.maxRequest <= 0 {
		s.maxRequest = DefaultMaxRequestBytes
	}
	if s.maxResponse <= 0 {
		s.maxResponse = DefaultMaxResponseBytes
	}
	if s.maxBundle <= 0 {
		s.maxBundle = DefaultMaxBundleBytes
	}

	for _, k := range cfg.PushKeys {
		sch := schemes.ByName(k.Scheme)
		if sch == nil {
			return nil, fmt.Errorf("git: unknown push signature scheme %q", k.Scheme)
		}
		pk, err := sch.UnmarshalBinaryPublicKey(k.PublicKey)
		if err != nil {
			return nil, fmt.Errorf("git: invalid push public key for %q: %w", k.Scheme, err)
		}
		s.schemes[k.Scheme] = sch
		s.pushKeys[k.Scheme] = append(s.pushKeys[k.Scheme], pk)
	}
	if cfg.AllowPush && len(s.pushKeys) == 0 {
		return nil, errors.New("git: AllowPush requires at least one authorized PushKey")
	}
	return s, nil
}

// ResolveRepo finds the on-disk git directory, preventing path traversal and
// symlink escapes outside the repositories directory.
func (s *Server) ResolveRepo(name string) (string, error) {
	if name == "" || strings.ContainsRune(name, '\x00') {
		return "", ErrInvalidRepoName
	}
	if filepath.IsAbs(name) || strings.HasPrefix(name, "/") || strings.HasPrefix(name, "\\") {
		return "", ErrInvalidRepoName
	}
	for _, elem := range strings.FieldsFunc(name, func(r rune) bool { return r == '/' || r == '\\' }) {
		if elem == "" || elem == "." || elem == ".." {
			return "", ErrInvalidRepoName
		}
	}
	clean := filepath.Clean(strings.ReplaceAll(name, "\\", "/"))
	if clean == "." || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return "", ErrInvalidRepoName
	}

	// Try exact, .git extension, or directory containing .git.
	candidates := []string{
		filepath.Join(s.reposDir, clean),
		filepath.Join(s.reposDir, clean+".git"),
		filepath.Join(s.reposDir, strings.TrimSuffix(clean, ".git")),
	}
	for _, cand := range candidates {
		real, err := filepath.EvalSymlinks(cand)
		if err != nil {
			continue
		}
		if !withinDir(s.realReposDir, real) {
			return "", ErrInvalidRepoName
		}
		info, err := os.Stat(real)
		if err != nil || !info.IsDir() {
			continue
		}
		if isGitDir(real) {
			return real, nil
		}
		dotGit, err := filepath.EvalSymlinks(filepath.Join(real, ".git"))
		if err == nil && withinDir(s.realReposDir, dotGit) {
			if infoDot, errDot := os.Stat(dotGit); errDot == nil && infoDot.IsDir() && isGitDir(dotGit) {
				return dotGit, nil
			}
		}
	}
	return "", fmt.Errorf("%w: %s", ErrRepoNotFound, name)
}

func withinDir(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return false
	}
	if rel == "." {
		return true
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

func isGitDir(path string) bool {
	head := filepath.Join(path, "HEAD")
	objects := filepath.Join(path, "objects")
	refs := filepath.Join(path, "refs")

	if _, err := os.Stat(head); err != nil {
		return false
	}
	if _, err := os.Stat(objects); err != nil {
		return false
	}
	if _, err := os.Stat(refs); err != nil {
		return false
	}
	return true
}

// Handle serves requests on conn until conn ends or ctx is canceled. Each
// request gets one response; a session can carry multiple requests.
func (s *Server) Handle(ctx context.Context, conn Conn) error {
	for {
		raw, err := conn.Recv(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, io.EOF) || errors.Is(err, os.ErrClosed) {
				return nil
			}
			return err
		}
		resp := s.handleRaw(ctx, raw)
		out, err := common.Marshal(&resp)
		if err != nil {
			return err
		}
		if err := conn.Send(ctx, out); err != nil {
			return err
		}
	}
}

func (s *Server) handleRaw(ctx context.Context, raw []byte) Response {
	var req Request
	if err := common.Unmarshal(raw, &req); err != nil {
		return Response{Error: publicError(ErrMalformedRequest)}
	}
	payload, err := s.handleRequest(ctx, &req)
	if err != nil {
		return Response{Error: publicError(err)}
	}
	limit := s.maxResponse
	if req.Action == ActionBundle {
		limit = s.maxBundle
	}
	return s.makeResponse(ctx, payload, limit)
}

func (s *Server) handleRequest(ctx context.Context, req *Request) ([]byte, error) {
	repoPath, err := s.ResolveRepo(req.Repo)
	if err != nil {
		return nil, err
	}
	switch req.Action {
	case ActionInfoRefs:
		return s.handleInfoRefs(ctx, req, repoPath)
	case ActionUploadPack:
		return s.handleUploadPack(ctx, req, repoPath)
	case ActionReceivePack:
		return s.handleReceivePack(ctx, req, repoPath)
	case ActionBundle:
		return s.handleBundle(ctx, req, repoPath)
	default:
		return nil, ErrUnsupportedCmd
	}
}

func (s *Server) readPayload(ctx context.Context, req *Request, limit int64) ([]byte, [32]byte, error) {
	if len(req.Payload) > 0 && len(req.PayloadStream) > 0 {
		return nil, [32]byte{}, ErrMalformedRequest
	}
	if len(req.PayloadStream) > 0 {
		if s.ph == nil || len(req.PayloadDigest) != sha256.Size {
			return nil, [32]byte{}, ErrMalformedRequest
		}
		rc, err := bacap.ReadCapFromBytes(req.PayloadStream)
		if err != nil {
			return nil, [32]byte{}, ErrMalformedRequest
		}
		var buf bytes.Buffer
		if err := stream.Fetch(ctx, s.ph, rc, &buf, limit, s.tuning); err != nil {
			if errors.Is(err, stream.ErrTooLarge) {
				return nil, [32]byte{}, ErrRequestTooLarge
			}
			return nil, [32]byte{}, fmt.Errorf("%w: stream fetch failed", ErrOperationFailed)
		}
		payload := buf.Bytes()
		sum := sha256.Sum256(payload)
		if !bytes.Equal(sum[:], req.PayloadDigest) {
			return nil, [32]byte{}, ErrMalformedRequest
		}
		return payload, sum, nil
	}

	payload := req.Payload
	if int64(len(payload)) > limit {
		return nil, [32]byte{}, ErrRequestTooLarge
	}
	sum := sha256.Sum256(payload)
	if len(req.PayloadDigest) > 0 && !bytes.Equal(req.PayloadDigest, sum[:]) {
		return nil, [32]byte{}, ErrMalformedRequest
	}
	return payload, sum, nil
}

func (s *Server) handleInfoRefs(ctx context.Context, req *Request, repoPath string) ([]byte, error) {
	if req.Service != "git-upload-pack" && req.Service != "git-receive-pack" {
		return nil, ErrUnsupportedSvc
	}
	if req.Service == "git-receive-pack" {
		empty := sha256.Sum256(nil)
		if err := s.authorizePush(req, empty); err != nil {
			return nil, err
		}
	}
	subCmd := strings.TrimPrefix(req.Service, "git-")
	out, err := s.runGit(ctx, s.maxResponse, "git", subCmd, "--stateless-rpc", "--advertise-refs", repoPath)
	if err != nil {
		return nil, err
	}

	var buf bytes.Buffer
	prefixPayload := fmt.Sprintf("# service=%s\n", req.Service)
	prefixPkt := fmt.Sprintf("%04x%s0000", len(prefixPayload)+4, prefixPayload)
	buf.WriteString(prefixPkt)
	buf.Write(out)
	return buf.Bytes(), nil
}

func (s *Server) handleUploadPack(ctx context.Context, req *Request, repoPath string) ([]byte, error) {
	payload, _, err := s.readPayload(ctx, req, s.maxRequest)
	if err != nil {
		return nil, err
	}
	return s.runGitWithStdin(ctx, s.maxResponse, payload, "git", "upload-pack", "--stateless-rpc", repoPath)
}

func (s *Server) handleReceivePack(ctx context.Context, req *Request, repoPath string) ([]byte, error) {
	if len(req.PayloadStream) > 0 {
		if len(req.PayloadDigest) != sha256.Size {
			return nil, ErrMalformedRequest
		}
		var digest [32]byte
		copy(digest[:], req.PayloadDigest)
		if err := s.authorizePush(req, digest); err != nil {
			return nil, err
		}
		payload, _, err := s.readPayload(ctx, req, s.maxRequest)
		if err != nil {
			return nil, err
		}
		return s.runGitWithStdin(ctx, s.maxResponse, payload, "git", "receive-pack", "--stateless-rpc", repoPath)
	}

	payload, digest, err := s.readPayload(ctx, req, s.maxRequest)
	if err != nil {
		return nil, err
	}
	if err := s.authorizePush(req, digest); err != nil {
		return nil, err
	}
	return s.runGitWithStdin(ctx, s.maxResponse, payload, "git", "receive-pack", "--stateless-rpc", repoPath)
}

func (s *Server) handleBundle(ctx context.Context, req *Request, repoPath string) ([]byte, error) {
	tmpFile, err := os.CreateTemp("", "pigeonhole-bundle-*.bundle")
	if err != nil {
		return nil, fmt.Errorf("%w: temp file failed", ErrOperationFailed)
	}
	tmpPath := tmpFile.Name()
	_ = tmpFile.Close()
	defer os.Remove(tmpPath)

	args := []string{"-C", repoPath, "bundle", "create", tmpPath}
	if req.Ref != "" {
		if err := s.validateBundleRef(ctx, req.Ref); err != nil {
			return nil, err
		}
		args = append(args, "--end-of-options", req.Ref)
	} else {
		args = append(args, "--all")
	}

	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Env = sanitizedGitEnv()
	cmd.Stderr = io.Discard
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("%w: bundle failed", ErrOperationFailed)
	}
	info, err := os.Stat(tmpPath)
	if err != nil {
		return nil, fmt.Errorf("%w: bundle stat failed", ErrOperationFailed)
	}
	if info.Size() > s.maxBundle {
		return nil, ErrResponseTooLarge
	}
	bundleData, err := os.ReadFile(tmpPath)
	if err != nil {
		return nil, fmt.Errorf("%w: bundle read failed", ErrOperationFailed)
	}
	return bundleData, nil
}

func (s *Server) validateBundleRef(ctx context.Context, ref string) error {
	if !strings.HasPrefix(ref, "refs/heads/") && !strings.HasPrefix(ref, "refs/tags/") {
		return ErrInvalidRef
	}
	if strings.HasPrefix(ref, "-") || strings.ContainsAny(ref, "\x00\n\r") {
		return ErrInvalidRef
	}
	cmd := exec.CommandContext(ctx, "git", "check-ref-format", ref)
	cmd.Env = sanitizedGitEnv()
	if err := cmd.Run(); err != nil {
		return ErrInvalidRef
	}
	return nil
}

func (s *Server) authorizePush(req *Request, digest [32]byte) error {
	if !s.allowPush {
		return ErrReadOnly
	}
	if req.PushKeyScheme == "" || len(req.PushSignature) == 0 {
		return ErrUnauthorized
	}
	sch := s.schemes[req.PushKeyScheme]
	if sch == nil {
		return ErrUnauthorized
	}
	keys := s.pushKeys[req.PushKeyScheme]
	if len(keys) == 0 {
		return ErrUnauthorized
	}
	msg := PushAuthMessage(req.Action, req.Service, req.Repo, digest)
	for _, pk := range keys {
		if sch.Verify(pk, msg, req.PushSignature, nil) {
			return nil
		}
	}
	return ErrUnauthorized
}

// PushAuthMessage returns the canonical bytes signed for an authorized push
// operation. digest is the SHA-256 of the request payload (empty payload for
// info-refs).
func PushAuthMessage(action Action, service, repo string, digest [32]byte) []byte {
	if service == "" && action == ActionReceivePack {
		service = "git-receive-pack"
	}
	return []byte(fmt.Sprintf("pigeonhole-git push v1\n%s\n%s\n%s\n%x\n", action, service, repo, digest))
}

func (s *Server) makeResponse(ctx context.Context, payload []byte, limit int64) Response {
	if int64(len(payload)) > limit {
		return Response{Error: publicError(ErrResponseTooLarge)}
	}
	resp := Response{Payload: payload}
	if s.fits(resp) {
		return resp
	}
	if s.ph == nil {
		return Response{Error: publicError(ErrResponseTooLarge)}
	}
	rc, err := stream.Publish(ctx, s.ph, bytes.NewReader(payload), s.tuning)
	if err != nil {
		return Response{Error: publicError(ErrOperationFailed)}
	}
	capBytes, err := rc.MarshalBinary()
	if err != nil {
		return Response{Error: publicError(ErrOperationFailed)}
	}
	resp = Response{PayloadStream: capBytes}
	if !s.fits(resp) {
		return Response{Error: publicError(ErrResponseTooLarge)}
	}
	return resp
}

func (s *Server) fits(resp Response) bool {
	if s.ph == nil {
		return true
	}
	raw, err := common.Marshal(&resp)
	return err == nil && len(raw) <= s.ph.MaxPlaintext()
}

func (s *Server) runGit(ctx context.Context, limit int64, name string, args ...string) ([]byte, error) {
	return s.runGitWithStdin(ctx, limit, nil, name, args...)
}

func (s *Server) runGitWithStdin(ctx context.Context, limit int64, stdin []byte, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env = sanitizedGitEnv()
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	out := &limitedBuffer{limit: limit}
	cmd.Stdout = out
	cmd.Stderr = io.Discard
	err := cmd.Run()
	if out.overflow {
		return nil, ErrResponseTooLarge
	}
	if err != nil {
		return nil, fmt.Errorf("%w: subprocess failed", ErrOperationFailed)
	}
	return out.buf.Bytes(), nil
}

// sanitizedGitEnv drops inherited Git repository overrides so server-side
// commands always operate on the requested repository path, even when the
// daemon or helper was started from inside another Git repository.
func sanitizedGitEnv() []string {
	env := os.Environ()
	out := make([]string, 0, len(env))
	for _, kv := range env {
		key, _, _ := strings.Cut(kv, "=")
		switch strings.ToUpper(key) {
		case "GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_OBJECT_DIRECTORY",
			"GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_NAMESPACE", "GIT_COMMON_DIR":
			continue
		}
		out = append(out, kv)
	}
	return out
}

type limitedBuffer struct {
	buf      bytes.Buffer
	limit    int64
	overflow bool
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	if int64(l.buf.Len()+len(p)) > l.limit {
		l.overflow = true
		return 0, ErrResponseTooLarge
	}
	l.buf.Write(p)
	return len(p), nil
}

func publicError(err error) string {
	switch {
	case errors.Is(err, ErrInvalidRepoName):
		return "git: invalid repository"
	case errors.Is(err, ErrRepoNotFound):
		return "git: repository not found"
	case errors.Is(err, ErrUnsupportedCmd):
		return "git: unsupported command"
	case errors.Is(err, ErrUnsupportedSvc):
		return "git: unsupported service"
	case errors.Is(err, ErrMalformedRequest):
		return "git: malformed request"
	case errors.Is(err, ErrInvalidRef):
		return "git: invalid ref"
	case errors.Is(err, ErrReadOnly):
		return "git: service is read-only"
	case errors.Is(err, ErrUnauthorized):
		return "git: push not authorized"
	case errors.Is(err, ErrRequestTooLarge):
		return "git: request too large"
	case errors.Is(err, ErrResponseTooLarge):
		return "git: response too large"
	default:
		return "git: repository operation failed"
	}
}
