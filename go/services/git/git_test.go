package git

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/katzenpost/hpqc/sign/schemes"
	"github.com/katzenpost/katzenpost/pigeonservice/common"
)

// mockConn connects two in-memory channels mimicking a duplex Pigeonhole session.
type mockConn struct {
	in  chan []byte
	out chan []byte
}

func newMockPair() (*mockConn, *mockConn) {
	c1 := make(chan []byte, 100)
	c2 := make(chan []byte, 100)
	return &mockConn{in: c1, out: c2}, &mockConn{in: c2, out: c1}
}

func (m *mockConn) Recv(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case msg, ok := <-m.in:
		if !ok {
			return nil, os.ErrClosed
		}
		return msg, nil
	}
}

func (m *mockConn) Send(ctx context.Context, msg []byte) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case m.out <- msg:
		return nil
	}
}

func initTestRepo(t *testing.T, dir, name string) string {
	t.Helper()
	repoPath := filepath.Join(dir, name)
	if err := os.MkdirAll(repoPath, 0755); err != nil {
		t.Fatalf("mkdir failed: %v", err)
	}

	runGit(t, repoPath, "init")
	runGit(t, repoPath, "config", "user.name", "Test Author")
	runGit(t, repoPath, "config", "user.email", "author@example.com")
	runGit(t, repoPath, "config", "commit.gpgsign", "false")

	testFile := filepath.Join(repoPath, "hello.txt")
	if err := os.WriteFile(testFile, []byte("Hello Pigeonhole Git!\n"), 0644); err != nil {
		t.Fatalf("write failed: %v", err)
	}

	runGit(t, repoPath, "add", "hello.txt")
	runGit(t, repoPath, "commit", "-m", "Initial commit")
	return repoPath
}

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	var out, stderr bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("git %v failed: %v: %s", args, err, stderr.String())
	}
	return out.String()
}

type testSession struct {
	ctx    context.Context
	cancel context.CancelFunc
	cli    *mockConn
	done   chan error
}

func startSession(t *testing.T, server *Server) *testSession {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	srvConn, cliConn := newMockPair()
	done := make(chan error, 1)
	go func() { done <- server.Handle(ctx, srvConn) }()
	return &testSession{ctx: ctx, cancel: cancel, cli: cliConn, done: done}
}

func (s *testSession) close() {
	s.cancel()
	select {
	case <-s.done:
	case <-time.After(2 * time.Second):
	}
}

func (s *testSession) request(t *testing.T, req *Request) Response {
	t.Helper()
	raw, err := common.Marshal(req)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	if err := s.cli.Send(s.ctx, raw); err != nil {
		t.Fatalf("send failed: %v", err)
	}
	rawResp, err := s.cli.Recv(s.ctx)
	if err != nil {
		t.Fatalf("recv failed: %v", err)
	}
	var resp Response
	if err := common.Unmarshal(rawResp, &resp); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	return resp
}

func TestServerPathSecurity(t *testing.T) {
	tmpDir := t.TempDir()
	initTestRepo(t, tmpDir, "valid-repo")
	initTestRepo(t, tmpDir, "repo..name")

	server, err := NewServer(tmpDir)
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}

	if _, err := server.ResolveRepo("valid-repo"); err != nil {
		t.Errorf("expected valid-repo to resolve, got: %v", err)
	}
	if _, err := server.ResolveRepo("repo..name"); err != nil {
		t.Errorf("expected repo..name to resolve, got: %v", err)
	}
	if _, err := server.ResolveRepo("valid-repo/hello.txt/.."); err == nil {
		t.Errorf("expected dot-dot path element to be rejected")
	}

	outside := t.TempDir()
	initTestRepo(t, outside, "outside-repo")
	if err := os.Symlink(filepath.Join(outside, "outside-repo"), filepath.Join(tmpDir, "escape")); err != nil {
		t.Fatal(err)
	}

	traversalCases := []string{
		"../etc/passwd",
		"../../secret",
		"/etc/passwd",
		"valid-repo/../../etc",
		"",
		".",
		"escape",
		"non-existent",
	}
	for _, tc := range traversalCases {
		if _, err := server.ResolveRepo(tc); err == nil {
			t.Errorf("expected error for %q, got nil", tc)
		}
	}
}

func TestInfoRefsAndBundleOnOneSession(t *testing.T) {
	tmpDir := t.TempDir()
	initTestRepo(t, tmpDir, "demo.git")
	server, err := NewServer(tmpDir)
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}
	sess := startSession(t, server)
	defer sess.close()

	resp := sess.request(t, &Request{Action: ActionInfoRefs, Repo: "demo.git", Service: "git-upload-pack"})
	if resp.Error != "" {
		t.Fatalf("unexpected error response: %s", resp.Error)
	}
	if !bytes.Contains(resp.Payload, []byte("# service=git-upload-pack")) {
		t.Errorf("expected pkt-line service header, got:\n%s", string(resp.Payload))
	}
	if !bytes.Contains(resp.Payload, []byte("refs/heads/")) {
		t.Errorf("expected refs advertisement, got:\n%s", string(resp.Payload))
	}

	resp = sess.request(t, &Request{Action: ActionBundle, Repo: "demo.git"})
	if resp.Error != "" {
		t.Fatalf("bundle error: %s", resp.Error)
	}
	if !bytes.HasPrefix(resp.Payload, []byte("# v2 git bundle")) && !bytes.HasPrefix(resp.Payload, []byte("# v3 git bundle")) {
		t.Errorf("expected git bundle magic header, got: %q", string(resp.Payload[:20]))
	}

	sha := strings.TrimSpace(runGit(t, filepath.Join(tmpDir, "demo.git"), "rev-parse", "HEAD"))
	want := fmt.Sprintf("want %s ofs-delta\n", sha)
	done := "done\n"
	uploadPayload := []byte(fmt.Sprintf("%04x%s0000%04x%s", len(want)+4, want, len(done)+4, done))
	resp = sess.request(t, &Request{Action: ActionUploadPack, Repo: "demo.git", Payload: uploadPayload})
	if resp.Error != "" {
		t.Fatalf("upload-pack error: %s", resp.Error)
	}
	if !bytes.Contains(resp.Payload, []byte("NAK")) || !bytes.Contains(resp.Payload, []byte("PACK")) {
		t.Errorf("expected NAK and PACK in upload-pack response, got %q", string(resp.Payload))
	}
}

func TestBundleRefValidation(t *testing.T) {
	tmpDir := t.TempDir()
	initTestRepo(t, tmpDir, "demo.git")
	server, err := NewServer(tmpDir)
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}
	sess := startSession(t, server)
	defer sess.close()

	for _, ref := range []string{"--all", "HEAD", "refs/heads/a b", "../refs/heads/main", "refs/remotes/origin/main"} {
		resp := sess.request(t, &Request{Action: ActionBundle, Repo: "demo.git", Ref: ref})
		if resp.Error != "git: invalid ref" {
			t.Errorf("ref %q: expected invalid ref error, got %q", ref, resp.Error)
		}
	}

	branch := strings.TrimSpace(runGit(t, filepath.Join(tmpDir, "demo.git"), "symbolic-ref", "--short", "HEAD"))
	resp := sess.request(t, &Request{Action: ActionBundle, Repo: "demo.git", Ref: "refs/heads/" + branch})
	if resp.Error != "" {
		t.Fatalf("valid ref bundle failed: %s", resp.Error)
	}
}

func TestReadOnlyAndErrors(t *testing.T) {
	tmpDir := t.TempDir()
	initTestRepo(t, tmpDir, "demo.git")
	server, err := NewServer(tmpDir)
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}
	sess := startSession(t, server)
	defer sess.close()

	resp := sess.request(t, &Request{Action: ActionReceivePack, Repo: "demo.git"})
	if resp.Error != "git: service is read-only" {
		t.Errorf("expected read-only error, got %q", resp.Error)
	}
	resp = sess.request(t, &Request{Action: ActionInfoRefs, Repo: "demo.git", Service: "git-receive-pack"})
	if resp.Error != "git: service is read-only" {
		t.Errorf("expected read-only info-refs error, got %q", resp.Error)
	}
	resp = sess.request(t, &Request{Action: ActionInfoRefs, Repo: "../outside", Service: "git-upload-pack"})
	if resp.Error != "git: invalid repository" || strings.Contains(resp.Error, tmpDir) {
		t.Errorf("expected sanitized invalid repository error, got %q", resp.Error)
	}
	resp = sess.request(t, &Request{Action: ActionInfoRefs, Repo: "missing.git", Service: "git-upload-pack"})
	if resp.Error != "git: repository not found" || strings.Contains(resp.Error, tmpDir) {
		t.Errorf("expected sanitized repo not found error, got %q", resp.Error)
	}
	resp = sess.request(t, &Request{Action: ActionInfoRefs, Repo: "demo.git", Service: "bogus"})
	if resp.Error != "git: unsupported service" {
		t.Errorf("expected unsupported service error, got %q", resp.Error)
	}
}

func TestPushAuthorization(t *testing.T) {
	tmpDir := t.TempDir()
	initTestRepo(t, tmpDir, "demo.git")
	sch := schemes.ByName("Ed25519")
	pub, priv, err := sch.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	pubBytes, err := pub.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewServerWithConfig(Config{
		ReposDir:  tmpDir,
		AllowPush: true,
		PushKeys:  []PushKey{{Scheme: sch.Name(), PublicKey: pubBytes}},
	})
	if err != nil {
		t.Fatalf("NewServerWithConfig failed: %v", err)
	}
	sess := startSession(t, server)
	defer sess.close()

	req := &Request{Action: ActionInfoRefs, Repo: "demo.git", Service: "git-receive-pack"}
	resp := sess.request(t, req)
	if resp.Error != "git: push not authorized" {
		t.Errorf("expected unauthorized, got %q", resp.Error)
	}

	empty := sha256.Sum256(nil)
	req.PushKeyScheme = sch.Name()
	req.PushSignature = sch.Sign(priv, PushAuthMessage(req.Action, req.Service, req.Repo, empty), nil)
	resp = sess.request(t, req)
	if resp.Error != "" {
		t.Errorf("expected authorized info-refs, got %q", resp.Error)
	}
	if !bytes.Contains(resp.Payload, []byte("refs/heads/")) {
		t.Errorf("expected refs advertisement")
	}

	// Wrong signature length/content is rejected.
	req.PushSignature = []byte("bad")
	resp = sess.request(t, req)
	if resp.Error != "git: push not authorized" {
		t.Errorf("expected unauthorized for bad signature, got %q", resp.Error)
	}

	// AllowPush requires an allowlist.
	if _, err := NewServerWithConfig(Config{ReposDir: tmpDir, AllowPush: true}); err == nil {
		t.Errorf("expected config error without push keys")
	}
}

func TestSizeLimits(t *testing.T) {
	tmpDir := t.TempDir()
	initTestRepo(t, tmpDir, "demo.git")
	server, err := NewServerWithConfig(Config{ReposDir: tmpDir, MaxResponseBytes: 16})
	if err != nil {
		t.Fatal(err)
	}
	sess := startSession(t, server)
	defer sess.close()
	resp := sess.request(t, &Request{Action: ActionInfoRefs, Repo: "demo.git", Service: "git-upload-pack"})
	if resp.Error != "git: response too large" {
		t.Errorf("expected response too large, got %q", resp.Error)
	}

	server2, err := NewServerWithConfig(Config{ReposDir: tmpDir, MaxRequestBytes: 4})
	if err != nil {
		t.Fatal(err)
	}
	sess2 := startSession(t, server2)
	defer sess2.close()
	resp = sess2.request(t, &Request{Action: ActionUploadPack, Repo: "demo.git", Payload: []byte("1234567890")})
	if resp.Error != "git: request too large" {
		t.Errorf("expected request too large, got %q", resp.Error)
	}
}
