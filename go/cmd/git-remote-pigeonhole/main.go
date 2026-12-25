// git-remote-pigeonhole is a native Git remote helper for the pigeonhole:// protocol.
//
// Usage by Git:
//
//	git clone pigeonhole://<service-id>/<repo-name>
//	git clone pigeonhole://local/<repo-name>
//	git fetch origin
//	git push origin main
//
// Remote mode resolves the 64-hex service ID through Pigeonhole discovery and
// dials the service over the mixnet. The thin client configuration is read
// from PIGEONHOLE_THINCLIENT_CONFIG. Local mode is only selected by the
// explicit host "local" and serves repositories from PIGEONHOLE_GIT_DIR.
//
// Push is enabled only when PIGEONHOLE_GIT_PUSH_KEY points to a JSON key file
// with the hpqc sign scheme and private key; local mode also needs the public
// key in that file to configure its in-process server allowlist.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"

	"github.com/katzenpost/katzenpost/client/config"
	"github.com/katzenpost/katzenpost/client/thin"
	"github.com/katzenpost/katzenpost/pigeonservice/common"
	"github.com/katzenpost/katzenpost/pigeonservice/discovery"

	client "github.com/katzenpost/pigeonhole_protocols/go/clients/git"
	ps "github.com/katzenpost/pigeonhole_protocols/go/pigeonservice"
	services "github.com/katzenpost/pigeonhole_protocols/go/services/git"
)

const pollInterval = common.DefaultPollInterval

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintf(os.Stderr, "usage: git-remote-pigeonhole <remote-name> <url>\n")
		os.Exit(1)
	}
	h, err := newRemoteHelper(os.Args[2])
	if err != nil {
		fmt.Fprintf(os.Stderr, "git-remote-pigeonhole: %v\n", err)
		os.Exit(1)
	}
	defer h.Close()
	if err := h.run(context.Background(), os.Stdin); err != nil {
		fmt.Fprintf(os.Stderr, "git-remote-pigeonhole: %v\n", err)
		os.Exit(1)
	}
}

type remoteHelper struct {
	repo     string
	local    bool
	service  [32]byte
	thinCfg  string
	pushKey  *client.PushKeyFile
	signer   *client.PushSigner
	client   *client.Client
	conn     services.Conn
	thin     *thin.ThinClient
	ph       common.Pigeonhole
	localEnd context.CancelFunc
	refs     map[string]string
	dryRun   bool
}

func newRemoteHelper(remoteURL string) (*remoteHelper, error) {
	u, err := url.Parse(remoteURL)
	if err != nil {
		return nil, fmt.Errorf("invalid URL %q: %w", remoteURL, err)
	}
	if u.Scheme != "pigeonhole" {
		return nil, fmt.Errorf("expected scheme 'pigeonhole', got %q", u.Scheme)
	}
	if u.Port() != "" {
		return nil, errors.New("pigeonhole URLs do not take a port")
	}
	repo := strings.TrimPrefix(u.Path, "/")
	if repo == "" {
		return nil, errors.New("missing repository path in URL")
	}

	h := &remoteHelper{repo: repo}
	if keyPath := os.Getenv("PIGEONHOLE_GIT_PUSH_KEY"); keyPath != "" {
		kf, err := client.ReadPushKeyFile(keyPath)
		if err != nil {
			return nil, err
		}
		signer, err := kf.Signer()
		if err != nil {
			return nil, err
		}
		h.pushKey = kf
		h.signer = signer
	}

	host := u.Hostname()
	if host == "local" {
		h.local = true
		dir := os.Getenv("PIGEONHOLE_GIT_DIR")
		if dir == "" {
			return nil, errors.New("local mode requires PIGEONHOLE_GIT_DIR")
		}
		srvCfg := services.Config{ReposDir: dir}
		if h.pushKey != nil {
			pub, err := h.pushKey.PublicKeyBytes()
			if err != nil {
				return nil, fmt.Errorf("local push mode requires %w", err)
			}
			srvCfg.AllowPush = true
			srvCfg.PushKeys = []services.PushKey{{Scheme: h.pushKey.Scheme, PublicKey: pub}}
		}
		srv, err := services.NewServerWithConfig(srvCfg)
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithCancel(context.Background())
		srvConn, cliConn := newPipePair()
		go func() { _ = srv.Handle(ctx, srvConn) }()
		h.localEnd = cancel
		h.conn = cliConn
		h.client = &client.Client{
			PushSigner:       h.signer,
			MaxRequestBytes:  services.DefaultMaxRequestBytes,
			MaxResponseBytes: services.DefaultMaxResponseBytes,
		}
		return h, nil
	}

	if len(host) != 64 {
		return nil, errors.New("remote host must be a 64-hex Pigeonhole service ID or 'local'")
	}
	rawID, err := hex.DecodeString(host)
	if err != nil || len(rawID) != 32 {
		return nil, errors.New("service ID must be 64 hexadecimal characters")
	}
	copy(h.service[:], rawID)
	h.thinCfg = os.Getenv("PIGEONHOLE_THINCLIENT_CONFIG")
	if h.thinCfg == "" {
		return nil, errors.New("remote mode requires PIGEONHOLE_THINCLIENT_CONFIG")
	}
	return h, nil
}

func (h *remoteHelper) Close() {
	if h.localEnd != nil {
		h.localEnd()
	}
	if h.thin != nil {
		h.thin.Close()
	}
}

func (h *remoteHelper) ensureClient(ctx context.Context) (*client.Client, services.Conn, error) {
	if h.client != nil && h.conn != nil {
		return h.client, h.conn, nil
	}
	cfg, err := thin.LoadFile(h.thinCfg)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to load thin client config: %w", err)
	}
	tc := thin.NewThinClient(cfg, &config.Logging{Level: "ERROR"})
	if err := tc.Dial(); err != nil {
		tc.Close()
		return nil, nil, fmt.Errorf("failed to dial thin client: %w", err)
	}
	ph := common.NewThinPigeonhole(tc)
	dir, err := discovery.NewAll(ph, nil, pollInterval)
	if err != nil {
		tc.Close()
		return nil, nil, fmt.Errorf("failed to initialize discovery: %w", err)
	}
	desc, err := dir.Lookup(ctx, common.ServiceID(h.service))
	if err != nil {
		tc.Close()
		return nil, nil, fmt.Errorf("service lookup failed: %w", err)
	}
	conn, err := ps.Dial(ctx, ph, desc, "git-remote-pigeonhole", pollInterval)
	if err != nil {
		tc.Close()
		return nil, nil, fmt.Errorf("failed to dial service: %w", err)
	}
	c := client.NewClient(ph)
	c.PushSigner = h.signer
	h.thin = tc
	h.ph = ph
	h.conn = conn
	h.client = c
	return c, conn, nil
}

func (h *remoteHelper) run(ctx context.Context, stdin io.Reader) error {
	r := bufio.NewReader(stdin)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		switch fields[0] {
		case "capabilities":
			fmt.Println("fetch")
			fmt.Println("option")
			if h.signer != nil {
				fmt.Println("push")
			}
			fmt.Println()
		case "option":
			h.handleOption(fields)
		case "list":
			forPush := len(fields) > 1 && fields[1] == "for-push"
			if err := h.list(ctx, forPush); err != nil {
				return err
			}
		case "fetch":
			batch, err := readBatch(r, line)
			if err != nil {
				return err
			}
			if err := h.fetch(ctx, batch); err != nil {
				return err
			}
		case "push":
			batch, err := readBatch(r, line)
			if err != nil {
				return err
			}
			if err := h.push(ctx, batch); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported command %q", fields[0])
		}
	}
}

func readBatch(r *bufio.Reader, first string) ([]string, error) {
	lines := []string{first}
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			if errors.Is(err, io.EOF) {
				return lines, nil
			}
			return nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			return lines, nil
		}
		lines = append(lines, line)
	}
}

func (h *remoteHelper) handleOption(fields []string) {
	if len(fields) < 2 {
		fmt.Println("unsupported")
		return
	}
	switch fields[1] {
	case "verbosity", "progress", "cloning", "force":
		fmt.Println("ok")
	case "dry-run":
		h.dryRun = len(fields) > 2 && fields[2] == "true"
		fmt.Println("ok")
	default:
		fmt.Println("unsupported")
	}
}

func (h *remoteHelper) advertisement(ctx context.Context, forPush bool) (map[string]string, string, error) {
	c, conn, err := h.ensureClient(ctx)
	if err != nil {
		return nil, "", err
	}
	service := "git-upload-pack"
	if forPush {
		service = "git-receive-pack"
	}
	raw, err := c.InfoRefs(ctx, conn, h.repo, service)
	if err != nil {
		return nil, "", err
	}
	refs, head, err := parseAdvertisement(raw)
	if err != nil {
		return nil, "", err
	}
	if forPush {
		h.refs = refs
	}
	return refs, head, nil
}

func (h *remoteHelper) list(ctx context.Context, forPush bool) error {
	refs, head, err := h.advertisement(ctx, forPush)
	if err != nil {
		return err
	}
	if head != "" {
		fmt.Printf("@%s HEAD\n", head)
	} else if sha, ok := refs["HEAD"]; ok {
		fmt.Printf("%s HEAD\n", sha)
	}
	names := make([]string, 0, len(refs))
	for name := range refs {
		if name == "HEAD" {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		fmt.Printf("%s %s\n", refs[name], name)
	}
	fmt.Println()
	return nil
}

func parseAdvertisement(raw []byte) (map[string]string, string, error) {
	packets, err := parsePktLines(raw)
	if err != nil {
		return nil, "", err
	}
	refs := make(map[string]string)
	head := ""
	for _, pkt := range packets {
		line := strings.TrimRight(string(pkt), "\r\n")
		if strings.HasPrefix(line, "# service=") || line == "" {
			continue
		}
		caps := ""
		if i := strings.IndexByte(line, 0); i >= 0 {
			caps = line[i+1:]
			line = line[:i]
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		sha, name := fields[0], fields[1]
		for _, c := range strings.Fields(caps) {
			if target, ok := strings.CutPrefix(c, "symref=HEAD:"); ok {
				head = target
			}
		}
		if strings.Trim(sha, "0") == "" || strings.HasSuffix(name, "^{}") {
			continue
		}
		refs[name] = sha
	}
	return refs, head, nil
}

func parsePktLines(data []byte) ([][]byte, error) {
	var packets [][]byte
	for len(data) > 0 {
		if len(data) < 4 {
			return nil, errors.New("truncated pkt-line length")
		}
		n, err := strconv.ParseInt(string(data[:4]), 16, 32)
		if err != nil {
			return nil, fmt.Errorf("invalid pkt-line length: %w", err)
		}
		data = data[4:]
		switch n {
		case 0, 1, 2:
			continue
		}
		if n < 4 || int(n)-4 > len(data) {
			return nil, errors.New("truncated pkt-line payload")
		}
		packets = append(packets, data[:int(n)-4])
		data = data[int(n)-4:]
	}
	return packets, nil
}

func (h *remoteHelper) fetch(ctx context.Context, lines []string) error {
	c, conn, err := h.ensureClient(ctx)
	if err != nil {
		return err
	}
	seen := make(map[string]bool)
	for _, line := range lines {
		fields := strings.Fields(line)
		if len(fields) < 3 || fields[0] != "fetch" {
			return fmt.Errorf("invalid fetch command %q", line)
		}
		name := fields[2]
		if seen[name] {
			continue
		}
		seen[name] = true
		ref := ""
		if strings.HasPrefix(name, "refs/heads/") || strings.HasPrefix(name, "refs/tags/") {
			ref = name
		}
		bundle, err := c.Bundle(ctx, conn, h.repo, ref)
		if err != nil {
			return fmt.Errorf("fetch %s: %w", name, err)
		}
		if err := unbundle(bundle); err != nil {
			return err
		}
	}
	fmt.Println()
	return nil
}

func unbundle(data []byte) error {
	f, err := os.CreateTemp("", "pigeonhole-remote-*.bundle")
	if err != nil {
		return fmt.Errorf("create bundle temp file: %w", err)
	}
	path := f.Name()
	defer os.Remove(path)
	if _, err := f.Write(data); err != nil {
		f.Close()
		return fmt.Errorf("write bundle temp file: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close bundle temp file: %w", err)
	}
	cmd := exec.Command("git", "bundle", "unbundle", path)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		return errors.New("git bundle unbundle failed")
	}
	return nil
}

type pushSpec struct {
	src, dst string
}

type pushUpdate struct {
	old, new, dst, src string
}

func (h *remoteHelper) push(ctx context.Context, lines []string) error {
	if h.signer == nil {
		return errors.New("push requires PIGEONHOLE_GIT_PUSH_KEY")
	}
	var specs []pushSpec
	for _, line := range lines {
		fields := strings.Fields(line)
		if len(fields) != 2 || fields[0] != "push" {
			continue
		}
		spec, err := parsePushSpec(fields[1])
		if err != nil {
			return err
		}
		specs = append(specs, spec)
	}
	if len(specs) == 0 {
		return errors.New("empty push batch")
	}
	if h.refs == nil {
		if _, _, err := h.advertisement(ctx, true); err != nil {
			return err
		}
	}
	if h.dryRun {
		for _, spec := range specs {
			fmt.Printf("ok %s\n", spec.dst)
		}
		fmt.Println()
		return nil
	}

	var updates []pushUpdate
	for _, spec := range specs {
		if err := validateRef(spec.dst); err != nil {
			return err
		}
		newSha := strings.Repeat("0", 40)
		if spec.src != "" {
			sha, err := revParse(spec.src)
			if err != nil {
				return err
			}
			newSha = sha
		}
		oldSha := h.refs[spec.dst]
		if oldSha == "" {
			oldSha = strings.Repeat("0", 40)
		}
		if oldSha == newSha {
			fmt.Printf("ok %s\n", spec.dst)
			continue
		}
		updates = append(updates, pushUpdate{old: oldSha, new: newSha, dst: spec.dst, src: spec.src})
	}
	if len(updates) == 0 {
		fmt.Println()
		return nil
	}

	needPack := false
	var packInput bytes.Buffer
	for _, u := range updates {
		if strings.Trim(u.new, "0") != "" {
			needPack = true
			packInput.WriteString(u.new + "\n")
			if strings.Trim(u.old, "0") != "" {
				packInput.WriteString("^" + u.old + "\n")
			}
		}
	}
	var pack []byte
	if needPack {
		cmd := exec.CommandContext(ctx, "git", "pack-objects", "--stdout", "--revs")
		cmd.Stdin = bytes.NewReader(packInput.Bytes())
		var out, errOut bytes.Buffer
		cmd.Stdout = &out
		cmd.Stderr = &errOut
		if err := cmd.Run(); err != nil {
			return errors.New("git pack-objects failed")
		}
		pack = out.Bytes()
	}

	var payload bytes.Buffer
	for i, u := range updates {
		line := fmt.Sprintf("%s %s %s", u.old, u.new, u.dst)
		if i == 0 {
			line += "\x00report-status"
		}
		line += "\n"
		fmt.Fprintf(&payload, "%04x%s", len(line)+4, line)
	}
	payload.WriteString("0000")
	payload.Write(pack)

	c, conn, err := h.ensureClient(ctx)
	if err != nil {
		return err
	}
	report, err := c.ReceivePack(ctx, conn, h.repo, payload.Bytes())
	if err != nil {
		return err
	}
	return h.printPushReport(report, updates)
}

func (h *remoteHelper) printPushReport(report []byte, updates []pushUpdate) error {
	packets, err := parsePktLines(report)
	if err != nil {
		return err
	}
	status := make(map[string]string)
	for _, pkt := range packets {
		line := strings.TrimRight(string(pkt), "\r\n")
		switch {
		case line == "unpack ok":
		case strings.HasPrefix(line, "unpack "):
			for _, u := range updates {
				status[u.dst] = "error " + u.dst + " unpack failed"
			}
		case strings.HasPrefix(line, "ok "):
			name := strings.TrimSpace(strings.TrimPrefix(line, "ok "))
			status[name] = "ok " + name
		case strings.HasPrefix(line, "ng "):
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				status[fields[1]] = "error " + fields[1] + " remote rejected"
			}
		}
	}
	for _, u := range updates {
		line, ok := status[u.dst]
		if !ok {
			line = "error " + u.dst + " no status"
		}
		fmt.Println(line)
		if strings.HasPrefix(line, "ok ") && h.refs != nil {
			h.refs[u.dst] = u.new
		}
	}
	fmt.Println()
	return nil
}

func parsePushSpec(spec string) (pushSpec, error) {
	spec = strings.TrimPrefix(spec, "+")
	parts := strings.SplitN(spec, ":", 2)
	if len(parts) != 2 {
		return pushSpec{}, fmt.Errorf("invalid push refspec %q", spec)
	}
	return pushSpec{src: parts[0], dst: parts[1]}, nil
}

func validateRef(ref string) error {
	if ref == "" || (!strings.HasPrefix(ref, "refs/heads/") && !strings.HasPrefix(ref, "refs/tags/")) {
		return fmt.Errorf("invalid ref %q", ref)
	}
	if strings.HasPrefix(ref, "-") || strings.ContainsAny(ref, "\x00\n\r") {
		return fmt.Errorf("invalid ref %q", ref)
	}
	if err := exec.Command("git", "check-ref-format", ref).Run(); err != nil {
		return fmt.Errorf("invalid ref %q", ref)
	}
	return nil
}

func revParse(ref string) (string, error) {
	if ref == "" || strings.HasPrefix(ref, "-") {
		return "", fmt.Errorf("invalid local ref %q", ref)
	}
	out, err := exec.Command("git", "rev-parse", "--verify", ref).Output()
	if err != nil {
		return "", fmt.Errorf("cannot resolve %q", ref)
	}
	sha := strings.TrimSpace(string(out))
	if len(sha) != 40 {
		return "", fmt.Errorf("invalid object ID for %q", ref)
	}
	return sha, nil
}

// pipeConn bridges an in-memory services.Server to the standard helper protocol.
type pipeConn struct {
	in  chan []byte
	out chan []byte
}

func newPipePair() (*pipeConn, *pipeConn) {
	c1 := make(chan []byte, 100)
	c2 := make(chan []byte, 100)
	return &pipeConn{in: c1, out: c2}, &pipeConn{in: c2, out: c1}
}

func (p *pipeConn) Recv(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case msg, ok := <-p.in:
		if !ok {
			return nil, os.ErrClosed
		}
		return msg, nil
	}
}

func (p *pipeConn) Send(ctx context.Context, msg []byte) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case p.out <- msg:
		return nil
	}
}
