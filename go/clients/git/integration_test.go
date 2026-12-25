package git_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/katzenpost/hpqc/sign/schemes"
	"github.com/katzenpost/katzenpost/core/log"
	"github.com/katzenpost/katzenpost/pigeonservice/common"
	"github.com/katzenpost/katzenpost/pigeonservice/common/phtest"
	"github.com/katzenpost/katzenpost/pigeonservice/discovery"
	"github.com/katzenpost/katzenpost/pigeonservice/voucher_router"

	gitclient "github.com/katzenpost/pigeonhole_protocols/go/clients/git"
	ps "github.com/katzenpost/pigeonhole_protocols/go/pigeonservice"
	"github.com/katzenpost/pigeonhole_protocols/go/protocols/stream"
	services "github.com/katzenpost/pigeonhole_protocols/go/services/git"
)

const testPoll = 10 * time.Millisecond

var fastTuning = &stream.Tuning{Window: 4, Poll: time.Millisecond}

func pluginKey(t *testing.T) *common.PluginKey {
	t.Helper()
	pub, priv, err := common.DefaultNIKE.GenerateKeyPair()
	require.NoError(t, err)
	return &common.PluginKey{Scheme: common.DefaultNIKE, Public: pub, Private: priv}
}

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	var out, stderr bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &stderr
	require.NoError(t, cmd.Run(), "git %v: %s", args, stderr.String())
	return strings.TrimSpace(out.String())
}

func randomBytes(n int, seed int64) []byte {
	b := make([]byte, n)
	rng := rand.New(rand.NewSource(seed)) //nolint:gosec // deterministic test data
	_, _ = rng.Read(b)
	return b
}

func initBareRepo(t *testing.T, reposDir, name string) string {
	t.Helper()
	bare := filepath.Join(reposDir, name)
	require.NoError(t, os.MkdirAll(bare, 0755))
	runGit(t, "", "init", "--bare", bare)
	runGit(t, bare, "symbolic-ref", "HEAD", "refs/heads/main")

	seed := filepath.Join(t.TempDir(), "seed")
	runGit(t, "", "clone", bare, seed)
	runGit(t, seed, "config", "user.name", "Test Seed")
	runGit(t, seed, "config", "user.email", "seed@example.com")
	runGit(t, seed, "config", "commit.gpgsign", "false")
	require.NoError(t, os.WriteFile(filepath.Join(seed, "big.txt"), randomBytes(12000, 42), 0644))
	runGit(t, seed, "add", "big.txt")
	runGit(t, seed, "commit", "-m", "initial big commit")
	runGit(t, seed, "push", "origin", "main")
	return bare
}

func pktLine(s string) string {
	return fmt.Sprintf("%04x%s", len(s)+4, s)
}

func buildPushPayload(t *testing.T, workDir, oldSha, newSha, ref string) []byte {
	t.Helper()
	cmd := exec.Command("git", "pack-objects", "--stdout", "--revs")
	cmd.Dir = workDir
	cmd.Stdin = strings.NewReader(newSha + "\n^" + oldSha + "\n")
	var pack, stderr bytes.Buffer
	cmd.Stdout = &pack
	cmd.Stderr = &stderr
	require.NoError(t, cmd.Run(), "pack-objects: %s", stderr.String())

	var payload bytes.Buffer
	payload.WriteString(pktLine(fmt.Sprintf("%s %s %s\x00report-status\n", oldSha, newSha, ref)))
	payload.WriteString("0000")
	payload.Write(pack.Bytes())
	return payload.Bytes()
}

func TestGitServiceOverRealPigeonholeSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	net := phtest.NewNetwork()
	logBackend, err := log.New("", "error", false)
	require.NoError(t, err)

	rkey := pluginKey(t)
	r, err := voucher_router.New(voucher_router.Config{
		Key: rkey, DBPath: filepath.Join(t.TempDir(), "router.db"),
		PollInterval: testPoll, Retention: time.Hour, Log: logBackend.GetLogger("router"),
	}, net)
	require.NoError(t, err)
	defer r.Close()
	net.AddService(voucher_router.RouterCapability, [32]byte{0xa0}, voucher_router.RouterCapability, common.PluginParams(rkey),
		func(_ context.Context, p []byte) []byte { return r.Handle(p) })

	dkey := pluginKey(t)
	d, err := discovery.New(discovery.Config{
		Key: dkey, DBPath: filepath.Join(t.TempDir(), "directory.db"),
		RefreshInterval: time.Hour, Log: logBackend.GetLogger("directory"),
	}, net)
	require.NoError(t, err)
	defer d.Close()
	net.AddService(discovery.DirectoryCapability, [32]byte{0xdd}, discovery.DirectoryCapability, common.PluginParams(dkey),
		func(_ context.Context, p []byte) []byte { return d.Handle(p) })

	reposDir := t.TempDir()
	bare := initBareRepo(t, reposDir, "big.git")

	sch := schemes.ByName("Ed25519")
	require.NotNil(t, sch)
	pub, priv, err := sch.GenerateKey()
	require.NoError(t, err)
	pubBytes, err := pub.MarshalBinary()
	require.NoError(t, err)

	server, err := services.NewServerWithConfig(services.Config{
		ReposDir:     reposDir,
		Pigeonhole:   net,
		AllowPush:    true,
		PushKeys:     []services.PushKey{{Scheme: sch.Name(), PublicKey: pubBytes}},
		StreamTuning: fastTuning,
	})
	require.NoError(t, err)

	dataDir := t.TempDir()
	key, err := common.LoadServiceKey(dataDir)
	require.NoError(t, err)
	adv, err := discovery.NewClient(net, key, testPoll)
	require.NoError(t, err)
	svc, err := ps.NewService(ps.Config{
		Key: key, DataDir: dataDir, DisplayName: "git", Advertiser: adv,
		PollInterval: testPoll, Log: logBackend.GetLogger("git"),
	}, net)
	require.NoError(t, err)
	defer svc.Close()
	go svc.Run(ctx, ps.HandlerFunc(func(ctx context.Context, s *ps.Session) {
		_ = server.Handle(ctx, s)
	}))

	reader, err := discovery.NewClient(net, nil, testPoll)
	require.NoError(t, err)
	var desc *common.ServiceDescriptor
	require.Eventually(t, func() bool {
		desc, err = reader.Lookup(ctx, svc.ID())
		return err == nil && len(desc.Routers) == 1
	}, 30*time.Second, 20*time.Millisecond)

	conn, err := ps.Dial(ctx, net, desc, "git test", testPoll)
	require.NoError(t, err)
	client := gitclient.NewClient(net)
	client.Tuning = fastTuning

	refs, err := client.InfoRefs(ctx, conn, "big.git", "git-upload-pack")
	require.NoError(t, err)
	require.Contains(t, string(refs), "refs/heads/main")

	// The bundle is several boxes; the service must offload it to a stream.
	bundle, err := client.Bundle(ctx, conn, "big.git", "")
	require.NoError(t, err)
	require.Greater(t, len(bundle), net.MaxPlaintext())
	require.True(t, bytes.HasPrefix(bundle, []byte("# v2 git bundle")) || bytes.HasPrefix(bundle, []byte("# v3 git bundle")))

	// Prepare an incremental commit with a large file so the push request
	// payload also exceeds one box and must use a stream.
	work := filepath.Join(t.TempDir(), "work")
	runGit(t, "", "clone", bare, work)
	runGit(t, work, "config", "user.name", "Pusher")
	runGit(t, work, "config", "user.email", "pusher@example.com")
	runGit(t, work, "config", "commit.gpgsign", "false")
	oldSha := runGit(t, work, "rev-parse", "HEAD")
	require.NoError(t, os.WriteFile(filepath.Join(work, "new.txt"), randomBytes(12000, 43), 0644))
	runGit(t, work, "add", "new.txt")
	runGit(t, work, "commit", "-m", "add large file")
	newSha := runGit(t, work, "rev-parse", "HEAD")

	payload := buildPushPayload(t, work, oldSha, newSha, "refs/heads/main")
	require.Greater(t, len(payload), net.MaxPlaintext())

	// Without a signature, push is rejected.
	_, err = client.ReceivePack(ctx, conn, "big.git", payload)
	require.Error(t, err)
	require.Contains(t, err.Error(), "push not authorized")

	// With an authorized hpqc signer, the signed push succeeds.
	client.PushSigner = gitclient.NewPushSigner(sch, priv)
	report, err := client.ReceivePack(ctx, conn, "big.git", payload)
	require.NoError(t, err)
	require.Contains(t, string(report), "unpack ok")
	require.Contains(t, string(report), "ok refs/heads/main")

	got := runGit(t, bare, "rev-parse", "refs/heads/main")
	require.Equal(t, newSha, got)
}
