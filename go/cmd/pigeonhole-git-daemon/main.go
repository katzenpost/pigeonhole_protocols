// pigeonhole-git-daemon serves Git repositories over the Pigeonhole mixnet
// service architecture.
package main

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/katzenpost/katzenpost/client/config"
	"github.com/katzenpost/katzenpost/client/thin"
	"github.com/katzenpost/katzenpost/core/log"
	"github.com/katzenpost/katzenpost/pigeonservice/common"
	"github.com/katzenpost/katzenpost/pigeonservice/discovery"

	ps "github.com/katzenpost/pigeonhole_protocols/go/pigeonservice"
	services "github.com/katzenpost/pigeonhole_protocols/go/services/git"
)

func main() {
	var (
		thinConfig   string
		dataDir      string
		reposDir     string
		logLevel     string
		pollInterval time.Duration
		allowPush    bool
		pushKeySpecs []string
	)
	cmd := &cobra.Command{
		Use:   "pigeonhole-git-daemon",
		Short: "Serve Git repositories over Katzenpost Pigeonhole",
		Long: `pigeonhole-git-daemon listens for incoming Git requests on its Pigeonhole
service mailbox and serves the repositories under --repos. It is read-only by
default. Push requires --allow_push and at least one authorized --push_key.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(pushKeySpecs) > 0 && !allowPush {
				return errors.New("--push_key requires --allow_push")
			}
			if allowPush && len(pushKeySpecs) == 0 {
				return errors.New("--allow_push requires at least one --push_key")
			}
			pushKeys, err := parsePushKeys(pushKeySpecs)
			if err != nil {
				return err
			}

			logBackend, err := log.New("", logLevel, false)
			if err != nil {
				return err
			}
			cfg, err := thin.LoadFile(thinConfig)
			if err != nil {
				return fmt.Errorf("failed to load thin client config: %w", err)
			}
			c := thin.NewThinClient(cfg, &config.Logging{Level: logLevel})
			if err := c.Dial(); err != nil {
				return fmt.Errorf("failed to dial thin client: %w", err)
			}
			defer c.Close()
			ph := common.NewThinPigeonhole(c)

			if err := os.MkdirAll(dataDir, 0o700); err != nil {
				return fmt.Errorf("failed to create data directory: %w", err)
			}
			absRepos, err := filepath.Abs(reposDir)
			if err != nil {
				return fmt.Errorf("invalid repos path: %w", err)
			}
			if err := os.MkdirAll(absRepos, 0o700); err != nil {
				return fmt.Errorf("failed to create repos directory: %w", err)
			}
			gitServer, err := services.NewServerWithConfig(services.Config{
				ReposDir:   absRepos,
				Pigeonhole: ph,
				AllowPush:  allowPush,
				PushKeys:   pushKeys,
			})
			if err != nil {
				return fmt.Errorf("failed to create git service: %w", err)
			}

			key, err := common.LoadServiceKey(dataDir)
			if err != nil {
				return fmt.Errorf("failed to load service key: %w", err)
			}
			adv, err := discovery.NewAll(ph, key, pollInterval)
			if err != nil {
				return fmt.Errorf("failed to create discovery advertiser: %w", err)
			}
			svc, err := ps.NewService(ps.Config{
				Key:          key,
				DataDir:      dataDir,
				DisplayName:  "git",
				Advertiser:   adv,
				PollInterval: pollInterval,
				Log:          logBackend.GetLogger("git-service"),
			}, ph)
			if err != nil {
				return fmt.Errorf("failed to create service: %w", err)
			}
			defer svc.Close()

			id := svc.ID()
			fmt.Println("Pigeonhole Git Service ID:")
			fmt.Println(hex.EncodeToString(id[:]))

			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			err = svc.Run(ctx, ps.HandlerFunc(func(ctx context.Context, s *ps.Session) {
				_ = gitServer.Handle(ctx, s)
			}))
			if ctx.Err() != nil {
				return nil
			}
			return err
		},
	}

	cmd.Flags().StringVar(&thinConfig, "thinclient_config", "", "thin client configuration file")
	cmd.Flags().StringVar(&dataDir, "datadir", "", "directory for the service's key and state")
	cmd.Flags().StringVar(&reposDir, "repos", "./repos", "directory containing Git repositories")
	cmd.Flags().StringVar(&logLevel, "log_level", "INFO", "log level (DEBUG, INFO, ERROR)")
	cmd.Flags().DurationVar(&pollInterval, "poll_interval", common.DefaultPollInterval, "how often a pending read is retried")
	cmd.Flags().BoolVar(&allowPush, "allow_push", false, "allow authorized receive-pack pushes (read-only by default)")
	cmd.Flags().StringArrayVar(&pushKeySpecs, "push_key", nil, "authorized push key as <scheme>:<base64-public-key> (repeatable)")
	for _, f := range []string{"thinclient_config", "datadir"} {
		_ = cmd.MarkFlagRequired(f)
	}
	if err := cmd.Execute(); err != nil {
		os.Exit(1)
	}
}

func parsePushKeys(specs []string) ([]services.PushKey, error) {
	keys := make([]services.PushKey, 0, len(specs))
	for _, spec := range specs {
		scheme, encoded, ok := strings.Cut(spec, ":")
		if !ok || scheme == "" || encoded == "" {
			return nil, fmt.Errorf("invalid --push_key %q: expected <scheme>:<base64-public-key>", spec)
		}
		pub, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return nil, fmt.Errorf("invalid --push_key %q: %w", scheme, err)
		}
		keys = append(keys, services.PushKey{Scheme: scheme, PublicKey: pub})
	}
	return keys, nil
}
