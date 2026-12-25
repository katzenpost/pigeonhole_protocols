package main

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func makePkt(s string) []byte {
	return []byte(fmt.Sprintf("%04x%s", len(s)+4, s))
}

func TestParseAdvertisement(t *testing.T) {
	sha := "0123456789012345678901234567890123456789"
	var raw bytes.Buffer
	raw.Write(makePkt("# service=git-upload-pack\n"))
	raw.Write([]byte("0000"))
	raw.Write(makePkt(fmt.Sprintf("%s refs/heads/main\x00multi_ack symref=HEAD:refs/heads/main\n", sha)))
	raw.Write(makePkt(fmt.Sprintf("%s refs/tags/v1\n", sha)))
	raw.Write(makePkt(fmt.Sprintf("%s refs/tags/v1^{}\n", sha)))
	raw.Write([]byte("0000"))

	refs, head, err := parseAdvertisement(raw.Bytes())
	require.NoError(t, err)
	require.Equal(t, "refs/heads/main", head)
	require.Equal(t, map[string]string{
		"refs/heads/main": sha,
		"refs/tags/v1":    sha,
	}, refs)
}

func TestParseEmptyAdvertisement(t *testing.T) {
	zero := "0000000000000000000000000000000000000000"
	var raw bytes.Buffer
	raw.Write(makePkt("# service=git-upload-pack\n"))
	raw.Write([]byte("0000"))
	raw.Write(makePkt(fmt.Sprintf("%s capabilities^{}\x00symref=HEAD:refs/heads/main\n", zero)))
	raw.Write([]byte("0000"))
	refs, head, err := parseAdvertisement(raw.Bytes())
	require.NoError(t, err)
	require.Empty(t, refs)
	require.Equal(t, "refs/heads/main", head)
}

func TestParsePushSpec(t *testing.T) {
	s, err := parsePushSpec("+refs/heads/main:refs/heads/main")
	require.NoError(t, err)
	require.Equal(t, pushSpec{src: "refs/heads/main", dst: "refs/heads/main"}, s)

	s, err = parsePushSpec(":refs/heads/gone")
	require.NoError(t, err)
	require.Equal(t, pushSpec{src: "", dst: "refs/heads/gone"}, s)

	_, err = parsePushSpec("missingcolon")
	require.Error(t, err)
}

func TestValidateRef(t *testing.T) {
	require.NoError(t, validateRef("refs/heads/main"))
	require.NoError(t, validateRef("refs/tags/v1"))
	for _, ref := range []string{"", "HEAD", "refs/heads/a b", "--force", "refs/remotes/origin/main"} {
		require.Error(t, validateRef(ref), ref)
	}
}
