package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/daydemir/stoarama/backend/internal/collation"
	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"golang.org/x/sync/errgroup"
)

type readProfilePeer string

const (
	readProfileJelly  readProfilePeer = "jelly"
	readProfileSunny  readProfilePeer = "sunny"
	readProfileDurham readProfilePeer = "durham"
)

func readProfilePeerPath(peer readProfilePeer, sha string) (string, string, error) {
	if !fleetHashString(sha) {
		return "", "", errors.New("read profile binary pin refused")
	}
	var home string
	switch peer {
	case readProfileJelly:
		home = "/Users/jelly"
	case readProfileSunny:
		home = "/Users/sunny"
	case readProfileDurham:
		home = "/Users/deniz"
	default:
		return "", "", errors.New("read profile peer refused")
	}
	return home, home + "/stoarama-keep20-fleet/bench-" + sha[:12] + "/stoaramactl.bin", nil
}

func fleetHashString(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// Durham is reachable only through the existing authorized Rolly SSH login.
// The fixed relay has no credential-loading command, local listener, forward,
// or capability in argv. Both SSH hops verify their existing pinned host keys.
func readProfileSSH(peer readProfilePeer, known, relaySHA, leafCommand string) ([]string, error) {
	if !fleetPathOK(known) {
		return nil, errors.New("read profile known-host path refused")
	}
	args := []string{"-T", "-F", "/dev/null", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
		"-o", "UserKnownHostsFile=" + known, "-o", "GlobalKnownHostsFile=/dev/null", "-o", "UpdateHostKeys=no",
		"-o", "ForwardAgent=no", "-o", "ClearAllForwardings=yes", "-o", "LogLevel=ERROR", "-o", "ConnectTimeout=10"}
	switch peer {
	case readProfileSunny:
		return append(args, fleetPeer, leafCommand), nil
	case readProfileDurham:
		if !fleetHashString(relaySHA) || strings.ContainsAny(leafCommand, "'\r\n") {
			return nil, errors.New("read profile relay pin refused")
		}
		relay := "ulimit -c 0 && test \"$(/usr/bin/shasum -a 256 /Users/rolly/.ssh/known_hosts | /usr/bin/cut -c1-64)\" = " + relaySHA +
			" && exec /usr/bin/ssh -T -F /dev/null -o BatchMode=yes -o StrictHostKeyChecking=yes" +
			" -o UserKnownHostsFile=/Users/rolly/.ssh/known_hosts -o GlobalKnownHostsFile=/dev/null -o UpdateHostKeys=no" +
			" -o ForwardAgent=no -o ClearAllForwardings=yes -o LogLevel=ERROR -o ConnectTimeout=10 deniz@durham-mac-mini '" + leafCommand + "'"
		return append(args, "rolly@rollys-mac-mini", relay), nil
	default:
		return nil, errors.New("read profile remote peer refused")
	}
}

func fleetReadProfile(ctx context.Context, cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("fleet-read-profile", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	in := fleetInputFlags(fs)
	peerRaw := fs.String("peer", "", "jelly, sunny, or durham")
	net := fs.Int("net", 0, "exact concurrent GET count: 1, 8 or 16")
	sha := fs.String("binary-sha256", "", "reviewed controller and worker binary digest")
	known := fs.String("known-hosts", "", "pinned existing Jelly known_hosts")
	knownSHA := fs.String("known-hosts-sha256", "", "known_hosts digest")
	relaySHA := fs.String("relay-known-hosts-sha256", "", "existing Rolly known_hosts digest (Durham only)")
	if fs.Parse(args) != nil || fs.NArg() != 0 || (*net != 1 && *net != 8 && *net != 16) || *in.ordinals {
		return errors.New("fleet read profile flags refused")
	}
	peer := readProfilePeer(*peerRaw)
	home, worker, err := readProfilePeerPath(peer, *sha)
	if err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil || !fleetHashMatches(exe, *sha) {
		return errors.New("read profile controller pin refused")
	}
	if cfg.ValidateR2() != nil || cfg.R2Endpoint != "https://"+cfg.R2AccountID+".r2.cloudflarestorage.com" {
		return errors.New("read profile exact R2 endpoint required")
	}
	if fleetStopFile("STOP-A") || fleetStopFile("FLEET-SEAL") {
		return errors.New("read profile issuance sealed")
	}
	pool, err := fleetControllerPool(ctx, cfg, true)
	if err != nil {
		return err
	}
	defer pool.Close()
	client, err := r2.New(ctx, archiveR2Config(cfg, nil))
	if err != nil {
		return errors.New("read profile R2 client refused")
	}
	w, originals, err := prepareFleetWork(ctx, pool, client, in)
	if err != nil {
		return err
	}
	lease := collation.FleetLease{Work: w, Host: cfg.R2AccountID + ".r2.cloudflarestorage.com", Bucket: cfg.R2Bucket,
		ExpiresAt: time.Now().Add(collation.FleetLeaseTTL - 5*time.Second), Net: *net, ReadBenchmark: true}
	if err := lease.Validate(time.Now()); err != nil {
		return err
	}
	ctx, cancel := context.WithDeadline(ctx, lease.ExpiresAt)
	defer cancel()
	var cmd *exec.Cmd
	if peer == readProfileJelly {
		if exe != worker {
			return errors.New("read profile local worker path differs")
		}
		cmd = exec.CommandContext(ctx, exe, "collation-v2", "fleet-read-worker", "--binary-sha256", *sha)
		cmd.Env = []string{"HOME=" + home, "PATH=/usr/bin:/bin", "GOTRACEBACK=none"}
	} else {
		if !fleetHashMatches(*known, *knownSHA) {
			return errors.New("read profile known hosts differ")
		}
		sshEnv := []string{"HOME=" + os.Getenv("HOME"), "PATH=/usr/bin:/bin", "SSH_AUTH_SOCK=" + os.Getenv("SSH_AUTH_SOCK")}
		probeArgs, err := readProfileSSH(peer, *known, *relaySHA, "/usr/bin/shasum -a 256 "+worker)
		if err != nil {
			return err
		}
		probeCtx, stop := context.WithTimeout(ctx, 20*time.Second)
		probe := exec.CommandContext(probeCtx, "/usr/bin/ssh", probeArgs...)
		probe.Env, probe.Stderr = sshEnv, io.Discard
		out, probeErr := probe.Output()
		stop()
		fields := strings.Fields(string(out))
		if probeErr != nil || len(fields) != 2 || fields[0] != *sha || fields[1] != worker {
			return errors.New("read profile remote worker pin differs")
		}
		leaf := "ulimit -c 0 && exec /usr/bin/env -i HOME=" + home + " PATH=/usr/bin:/bin GOTRACEBACK=none " + worker +
			" collation-v2 fleet-read-worker --binary-sha256 " + *sha
		sshArgs, err := readProfileSSH(peer, *known, *relaySHA, leaf)
		if err != nil {
			return err
		}
		cmd = exec.CommandContext(ctx, "/usr/bin/ssh", sshArgs...)
		cmd.Env = sshEnv
	}
	cmd.Stderr = io.Discard
	rd, err := cmd.StdoutPipe()
	if err != nil {
		return errors.New("read profile pipe refused")
	}
	wr, err := cmd.StdinPipe()
	if err != nil {
		return errors.New("read profile pipe refused")
	}
	if err := cmd.Start(); err != nil {
		return errors.New("read profile worker refused")
	}
	started := time.Now()
	pinned := make(map[int64]r2.ObjectHead, len(w.Clips))
	guard := func(ctx context.Context) error {
		if fleetStopFile("FLEET-SEAL") {
			return errors.New("read profile issuer sealed")
		}
		return fleetGuard(ctx, pool, client, w)
	}
	result, err := collation.ServeFleetSources(ctx, rd, wr, lease, func(ctx context.Context, c collation.Clip, ttl time.Duration) (r2.PresignedRequest, error) {
		return fleetMintSource(ctx, pool, client, pinned, originals[c.ClipID], c, ttl)
	}, guard, time.Now, func(e collation.FleetAuditEvent) {
		b, _ := json.Marshal(e)
		log.Printf("fleet_read_profile peer=%s net=%d %s", peer, *net, b)
	})
	_ = wr.Close()
	if err != nil {
		cancel()
	}
	waitErr := cmd.Wait()
	if err != nil || waitErr != nil || result.ReadMeasurement == nil || result.ManifestSHA != "" || len(result.VerifiedClipIDs) != len(w.Clips) {
		return errors.New("read profile incomplete or unverified")
	}
	m := result.ReadMeasurement
	fmt.Printf("fleet_read_measurement peer=%s net=%d clips=%d bytes=%d worker_elapsed_ns=%d controller_elapsed_ns=%d\n",
		peer, m.Net, m.Clips, m.Bytes, m.ElapsedNS, time.Since(started).Nanoseconds())
	return nil
}

func fleetReadWorkerEnvAllowed(env []string) bool {
	seen := map[string]bool{}
	for _, entry := range env {
		k, v, ok := strings.Cut(entry, "=")
		if !ok || v == "" || seen[k] {
			return false
		}
		switch k {
		case "HOME", "PATH", "GOTRACEBACK":
			seen[k] = true
		default:
			return false
		}
	}
	return len(seen) == 3
}

// No config.Load, no files or local publish store writes. Every GET is the
// existing validated strict conditional reader, hashed to io.Discard.
func fleetReadWorker(ctx context.Context, args []string, rd io.Reader, wr io.Writer) error {
	fs := flag.NewFlagSet("fleet-read-worker", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	sha := fs.String("binary-sha256", "", "reviewed worker digest")
	if fs.Parse(args) != nil || fs.NArg() != 0 || !fleetReadWorkerEnvAllowed(os.Environ()) {
		return errors.New("read profile worker configuration refused")
	}
	exe, err := os.Executable()
	if err != nil || !fleetHashMatches(exe, *sha) {
		return errors.New("read profile worker pin refused")
	}
	var lease collation.FleetLease
	if err := collation.ReadFleetFrame(rd, &lease); err != nil {
		return err
	}
	if !lease.ReadBenchmark || lease.MediaTool != "" {
		return errors.New("read profile lease mode refused")
	}
	if err := lease.Validate(time.Now()); err != nil {
		return err
	}
	for _, c := range lease.Work.Clips {
		if c.CaptureLeaseOrdinal != 0 {
			return errors.New("read profile non-null lease refused")
		}
	}
	ctx, cancel := context.WithDeadline(ctx, lease.ExpiresAt)
	defer cancel()
	store := collation.NewFleetSourceStore(lease, rd, wr, "")
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(lease.Net)
	started := time.Now()
	var bytes int64
	for _, c := range lease.Work.Clips {
		bytes += c.SizeBytes
		group.Go(func() error {
			n, h, err := store.Download(ctx, c, "")
			if err != nil || n != c.SizeBytes || h != c.SHA256 {
				return errors.New("read profile exact source failed")
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	return store.Measured(bytes, time.Since(started))
}
