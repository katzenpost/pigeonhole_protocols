# pigeonhole-git

Git repositories over Pigeonhole, as a service and a native Git remote helper.
A client asks for refs or a self-contained bundle with one request; the
service runs Git locally and returns the result. Large payloads and replies
are carried by [`go/protocols/stream`](../go/protocols/stream) because one
Pigeonhole box holds only `MaxPlaintext()` bytes (about 1.5 KB on the mixnet,
smaller on mesh links).

## Running the service

Build and install the binaries, then start the daemon with a Katzenpost thin
client configuration:

```
cd go
go build -o ../bin/git-remote-pigeonhole ./cmd/git-remote-pigeonhole
go build -o ../bin/pigeonhole-git-daemon ./cmd/pigeonhole-git-daemon

pigeonhole-git-daemon \
  --thinclient_config thinclient.toml \
  --datadir ./git-service-data \
  --repos ./repos
```

The daemon prints its 64-hex Pigeonhole service ID and serves the Linux and
macOS style repositories under `--repos` (bare repositories or working trees
with `.git`).

The service is **read-only by default**. `receive-pack` and for-push
`info-refs` are refused unless the operator opts in:

```
pigeonhole-git-daemon ... \
  --allow_push \
  --push_key Ed25519:<base64-public-key> \
  [--push_key <scheme>:<base64-public-key> ...]
```

Any hpqc `sign` scheme in `github.com/katzenpost/hpqc/sign/schemes` can be
used. Every push request is signed over the action, service, repository and
SHA-256 of the payload. The key must be in the daemon allowlist. The service
sends fixed error strings instead of Git stderr; request, response and bundle
sizes are bounded.

## Client remote helper

Install `git-remote-pigeonhole` and clone or fetch with a service ID:

```
export PIGEONHOLE_THINCLIENT_CONFIG=/path/to/thinclient.toml
git clone pigeonhole://<64-hex-service-id>/project.git
git fetch origin
```

The helper resolves the service through Pigeonhole discovery, dials it with
`ps.Dial`, lists refs and fetches a bundle in one request per operation. It
does not use an interactive `connect` stream.

Local mode is explicit and never selected for a real service ID:

```
PIGEONHOLE_GIT_DIR=/srv/repos \
  git clone pigeonhole://local/project.git
```

To push, provide a JSON key file with an hpqc sign scheme, private key and
(optionally, for local mode) the public key:

```
{
  "scheme": "Ed25519",
  "public_key": "<base64>",
  "private_key": "<base64>"
}
```

```
export PIGEONHOLE_GIT_PUSH_KEY=/path/to/push-key.json
git push origin main
```

The helper only advertises `push` when `PIGEONHOLE_GIT_PUSH_KEY` is set. The
signed request is still refused by a read-only service or by a key not in the
daemon allowlist.

## Wire operations

| action | request | response |
|---|---|---|
| `info-refs` | repository and service (`git-upload-pack` or `git-receive-pack`) | pkt-line ref advertisement |
| `bundle` | repository and optional validated ref under `refs/heads/` or `refs/tags/` | Git bundle |
| `upload-pack` | repository and stateless negotiation input | pkt-line/pack output |
| `receive-pack` | repository, signed payload, ref updates and pack | receive-pack report |

A payload larger than a box is published to a Pigeonhole stream; the request
carries the serialized `bacap.ReadCap` in `PayloadStream` and its SHA-256 in
`PayloadDigest`. A reply larger than a box is published the same way and the
response carries the read cap in `PayloadStream`. Both sides fetch the stream
in windows and keep only a bounded amount buffered.

Local mode exists for testing and self-contained demos. The
`pigeonhole-git-demo` command runs an in-memory service, native clone and a
signed native push without external network access.
