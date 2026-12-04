# Serving GSS delivery from the NAS (goal 4)

Deniz, verbatim: "gss delivery page moved to SCL systems pointing to NAS".
2026-12-02: "i can get scl ok but it should be read and download only no
delete. and we can do it all with our existing nas access + some aws system
right?" Cost goal: "stoarama storage costs == $0 , stoarama service costs <
$20 month".

**Answer: yes.** Our NAS client opens an outbound-only tunnel to a small relay
in SCL's AWS account, and AWS CloudFront serves the files. MIT needs no firewall
change and nothing can be written or deleted. The download egress cost picks the
design: use CloudFront's $15/month flat-rate plan, not plain AWS egress.

## Recommendation

```
researcher ──HTTPS──▶ CloudFront (Pro flat-rate, SCL account)
                          │ origin fetch (free inside AWS)
                          ▼
                   EC2 t4g.micro running frps (SCL account)
                          ▲ outbound TLS tunnel opened by the NAS (no inbound port at MIT)
                          │
       NAS container: frpc ──▶ 127.0.0.1 read-only file server ──▶ /clips (existing files)
```

| Item (us-east-1, on demand) | $/month |
|---|---|
| CloudFront Pro flat-rate plan: 50 TB and 10M requests a month, **no overage charges** | 15.00 |
| EC2 t4g.micro relay (2 vCPU, 1 GB) | 6.13 |
| Public IPv4 address | 3.65 |
| 8 GB gp3 disk | 0.64 |
| EC2 → CloudFront origin transfer | 0.00 |
| **Total, on SCL's AWS bill** | **≈ 25.42** |
| Stoarama's own cost | **0** |

- The bill is bounded. A full 7.9 TB download costs the same $25. So does abuse: above the
  allowance AWS adjusts performance and never bills overage.
- Speed: t4g.micro sustains about 64 Mbit/s (≈ 0.7 TB/day) and bursts higher. CloudFront caches
  repeat downloads at the edge. For more speed, t4g.small (+$6/month) doubles it.
- Optional trims: a 1-year savings plan (≈ −$2), or t4g.nano (−$3, half the speed). If SCL
  already has a server with a public address, frps can run there instead of EC2. That removes
  $10.42 and leaves CloudFront at $15.

### Compared

| Option | Monthly | Full 7.9 TB download | Verdict |
|---|---|---|---|
| **CloudFront Pro + t4g.micro relay** | ≈ $25 (SCL) | $0 extra | **Recommended**: bounded and AWS-native |
| Plain EC2 or Lightsail relay, no CDN | $4–10 | ≈ $710 at $0.09/GB | Rejected: egress |
| CloudFront pay-as-you-go + relay | ≈ $10 | first 1 TB free, then $0.085/GB ≈ $590 | Cheaper only while downloads stay under 1 TB/month; unbounded |
| Lambda relay | n/a | ≈ $710 egress | Not possible: a tunnel needs a long-lived listener |
| Cloudflare Tunnel, free account | $0 | $0 | Rejected: Cloudflare's CDN terms forbid serving video from outside Cloudflare storage on Free/Pro/Business, and Tunnel public hostnames are covered. Cloudflare can redirect or disable it mid-delivery |
| Oracle Cloud Always Free VM | $0 | $0 up to 10 TB/month | Fallback if SCL won't pay $25; not AWS; free-tier reclaim risk |
| Hetzner VM (EU, 20 TB included) | ≈ $5 | $0 | Fallback; not AWS |
| Tailscale Funnel | $0 | n/a | Rejected: bandwidth-limited and not for public distribution |

The flat-rate plans exclude AWS Free Tier accounts, and VPC (private) origins need the $200 Business
plan, so the relay keeps a public IP that only CloudFront can reach. Sources:
[CloudFront flat-rate plans](https://docs.aws.amazon.com/PricingPlanManager/latest/UserGuide/plans.html),
[CloudFront flat-rate details](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/flat-rate-pricing-plan.html),
[CloudFront pricing](https://aws.amazon.com/cloudfront/pricing/),
[Cloudflare video terms](https://developers.cloudflare.com/fundamentals/reference/policies-compliances/delivering-videos-with-cloudflare/).

## Read and download only, enforced at five layers

1. **NAS file server** (`DeliveryRequestHandler` in `clients/nas-pull/stoarama_pull.py`) answers GET and HEAD only. Every other
   method gets 405 before any disk access. It opens files read-only and contains no write, rename or
   delete code.
2. **No path from the URL ever reaches the filesystem.** A URL is `/v1/<sha256>/<delivery path>`.
   The server looks that string up in the name map and refuses anything not in it. The map comes from
   the API: delivery path → NAS paths where the copy queue or collation recorded that exact object
   (same R2 key, sha256 and size). The NAS path must be relative, without
   `..`, and stay inside `/clips` after resolving. It is opened one directory at a time with `O_NOFOLLOW`, so no component may be a link. It must be a
   regular file of the exact size. Traversal is impossible by construction.
3. **Loopback only.** The server binds 127.0.0.1 inside the container, and docker-compose still
   publishes no ports. Only the local frpc reaches it.
4. **The tunnel forwards one TCP port and nothing else.** frps can open connections to that one
   local port. It cannot run commands or reach other NAS services.
5. **CloudFront** allows GET/HEAD only. The relay's port is open only to CloudFront's
   origin-facing address list.

**The tunnel writes nothing on the NAS.** The verified frpc binary and its config (which holds the
relay token) live only in in-memory files (`memfd`), and frpc runs from them. No path under `/state`
or `/clips` is created, changed or removed.

**Deletes, anywhere.** Nothing in this feature deletes on the NAS, in R2 or in the database. Off the
NAS:
- The page build removes nothing. It creates the output folder only after the gate passes and writes
  into it, with `summary.json` last; a failed write leaves the folder for inspection.
- The researcher's one-liner runs the hash-checked downloader in memory, with no temp file.
- The downloader itself, shared with today's page, finishes each file on the researcher's machine by
  linking its verified partial to the final name and removing that partial.

**What "stop" means.** Switching to `off` or `check` makes the NAS refuse new requests and close
every open download connection at once, even if frpc could not be killed. Ten minutes without a
confirmed switch does the same at the next poll. Until then the server refuses new requests and stops
each transfer at its next 8 MiB chunk. `off` and `check` also kill frpc. Neither stops CloudFront from
delivering bytes it has already fetched or cached: revoking those takes a CloudFront invalidation.

**Off by default, one switch.** The API env `NAS_DELIVERY_SERVE_MODE` is `off` (default), `check`
or `serve`. `check` makes the NAS fetch the map and report what is present, and serve nothing.
`off` stops the server and the tunnel within one poll (2 minutes). Once the switch has gone unconfirmed
for 10 minutes, a watchdog thread closes every connection and the server answers 503, however long
the loop is blocked. The map refreshes hourly. Once it is two hours old with refreshes still failing
(about an hour of failures), the NAS serves nothing until a refresh succeeds. A leftover frpc from an earlier client image (a self-update execs in
place, and the client is the container's PID 1) is still the client's child. On every `off` or
`check` poll, and before each tunnel start, the client stops and reaps any child running the memory
frpc. It never signals a process that is not its own child, so a reused pid can't be hit. The scan runs
before the file server opens, and switching off closes the file server even if the scan fails. A
failure is logged as an ERROR and retried next poll. frpc output is redacted before it is printed.

### Why no hard-link `delivery/` folder (changed from the consult's plan)

The client refuses any media file whose link count isn't 1. Cleanup raises "cleanup source or
sidecar must have exactly one link" (`stoarama_pull.py:3001`, `:3082`). The joined lane quarantines
"joined final has an unknown hardlink" (`:24119`, `:23833`, `:24102`). A hard link to a served file
would stall cleanup and quarantine joined files. The name map gives researchers the same delivery
names, uses zero extra space, and makes **zero** writes to the NAS. A file that cleanup removes
simply stops being served, and the gate and probe report it.

## Auth: public links, like today

Today's page is public. The new one is too: a plain `https://<files host>/v1/<sha256>/<path>` per
file. Signed URLs would need a signing service and keys, for no gain on a public dataset, and the
flat-rate plan already caps cost. The sha256 in the path makes every URL immutable, so CloudFront
caches safely without custom cache policies (Pro has none). A changed file gets a new URL.

## The page variant

`backend/scripts/gss/nas_page.py build` turns a published generation into a static folder:

- `index.html`: streams with file count, size, and a one-line download command each;
- `manifests/<stream>.json`: each stream's published manifest, byte-for-byte;
- `download.py`: the existing `download_script.py`, which with `--files-base` fetches media from
  the NAS base URL and verifies each file's size and sha256 as before;
- `files.tsv`: path, size, sha256 and URL for every file, for wget/curl users.

The files base URL is a build flag, so switching hosts means rebuilding. **Publish gate:** the build
HEADs every served file at the base URL and needs 200, the exact Content-Length and an ETag equal to
its sha256. Otherwise it writes no output folder. Until the tunnel is up, the gate fails closed.

The gate proves what researchers will reach through CloudFront. Its ETag is the map's recorded
sha256, not a fresh hash of NAS bytes, and a CloudFront cache can outlive a NAS file. So publishing
needs both: the gate passing, **and** the NAS's own disk check (the `delivery-serve` client log line)
showing `missing=0` for that generation. The downloader hashes every file and never finalizes one
whose sha256 differs; it keeps that partial for inspection.

## Progress probe

- `stoaramactl delivery-serve-map --registry <registry.json.gz> [--unmapped FILE.tsv]`: read-only DB
  report. Served files with a known NAS path versus none, in count and bytes, plus a TSV of those
  without one. Measured 2026-12-02 on cacb0219: 55,153 files / 5.876 TB mapped and 5,604 files /
  2.015 TB unmapped. The unmapped ones are the experimental repairs and clock-prestitch files the
  served-copy route is adding; their copy rows then supply the NAS path.
- In `check` or `serve` mode the client logs one line per map refresh (`delivery-serve generation=…
  served=… present=… missing=… missing_bytes=…`). The line reaches `nas_client_logs`, so the
  disk-level truth is readable without NAS access.
- After cutover, the gate rerun against the public URL is the end-to-end proof.

## What SCL must do (forwardable)

> We'd like to serve the Global Street Scores dataset from our NAS at MIT through your AWS account.
> It is read and download only: nothing can be changed or deleted on the NAS.
>
> 1. **OK the connection.** Our software on the NAS opens one outbound encrypted connection to a
>    small relay server in your AWS account, and sends files over it as researchers download them.
>    MIT needs no firewall change and no open inbound port.
> 2. **AWS, about $25/month, in an account that is not on the AWS Free Tier plan:**
>    - one t4g.micro EC2 instance in us-east-1 with an Elastic IP. Run our setup script on it
>      (`sudo bash setup-relay.sh`). It installs the relay (frp 0.71.1) and creates its key;
>    - one CloudFront distribution on the **Pro flat-rate plan ($15/month, 50 TB, no overage
>      charges)**, pointing at that instance, GET/HEAD only;
>    - optionally a hostname such as `gss-files.<your domain>` for the download links, and an S3
>      bucket or your existing site to host the static page (a few MB).
> 3. **Send us** the instance's address and the relay key through a secure channel (a 1Password
>    share or similar).
>
> Plain AWS data-transfer pricing would cost about $700 each time someone downloads the full
> 7.9 TB. The flat-rate plan is what keeps the bill fixed.

## Relay settings (SCL's EC2)

`infra/nas-delivery-relay/setup-relay.sh` sets up the relay. Run it once as root on the instance:
- It downloads the pinned frps for the instance's architecture. It checks the sha256 of both the
  archive and the binary, on every run.
- It creates the config below with a fresh 44-character key. The key is never printed; SCL reads it
  with `sudo grep auth.token /etc/frp/frps.toml` and sends it to us through a secure channel.
- It runs `frps verify` on the config, and installs a hardened systemd unit. The unit uses
  `DynamicUser`, so frps never runs as root, and passes the config in as a systemd credential.
- It starts the service and checks that it is still running 3 seconds later.

It only creates things. A rerun keeps what exists. A config, unit, archive or binary that differs is
refused, not replaced. CI runs the script under a scratch root against the real release.

The tunnel's TLS (`transport.tls.enable`) encrypts traffic but frpc does not verify the relay's
certificate, which is frp's default. Integrity still holds end to end: the downloader checks every
file's sha256 against the published manifest and never keeps a file that differs.

frps 0.71.1 (`frp_0.71.1_linux_arm64.tar.gz`, sha256
`8edf590b0c396fa42f9c147121a76af83cfc2002b08f5aef0ea1008c43482019`) with `/etc/frp/frps.toml`:

```toml
bindPort = 7000
auth.method = "token"
auth.token = "<random 32+ characters from A-Z a-z 0-9 . _ ~ + / = -, shared once with us>"
transport.tls.force = true
allowPorts = [{ single = 8080 }]
```

- Security group: 7000/tcp open for the NAS's tunnel. 8080/tcp open only to the managed prefix list
  `com.amazonaws.global.cloudfront.origin-facing`.
- CloudFront: custom origin `<instance public DNS>`, HTTP only, port 8080. Viewer protocol: redirect
  to HTTPS. Allowed methods: GET, HEAD. Default cache settings. Pro flat-rate plan.

The NAS client pins frpc 0.71.1 for linux/amd64 (the NAS reports x86_64). It downloads frpc into
memory when the tunnel first starts, checks the archive's and the binary's sha256, and runs it from
a memory file. CI runs that pinned binary from memory against the generated config (`frpc verify`).
The relay token is 16–256 characters from `A-Z a-z 0-9 . _ ~ + / = -`.

## Operate

```sh
# progress, read-only (Jelly, DATABASE_URL in env)
stoaramactl delivery-serve-map --registry registry.json.gz --unmapped unmapped.tsv
# the NAS's own count, once mode is check or serve
SELECT received_at, l->>'message' FROM nas_client_logs, jsonb_array_elements(lines) l
 WHERE connection_id=13 AND l->>'message' LIKE 'delivery-serve%' ORDER BY received_at DESC LIMIT 5;
# publish the page (refuses unless every file is served exactly)
python3 backend/scripts/gss/nas_page.py --registry registry.json.gz \
  --files-base https://<cloudfront host> --out gss-nas-page --failures gate-failures.tsv
```

Tests:
- `clients/nas-pull/test_delivery_serve.py`;
- `backend/scripts/gss/test_nas_page.py`, which builds a page against the real NAS server and runs
  its downloader;
- `infra/nas-delivery-relay/test_setup_relay.py`;
- Go `TestNASDeliveryServe*`.

## Rollout (after SCL)

0. Release the client that carries the serve thread. The NAS client
   `r2-copy-v8-served-copy` was cut from 385174fe before #737 merged, so it has
   no serve thread. `r2-copy-v8-delivery-serve` carries it (switched off), with
   its copy floor at `R2_COPY_FLOOR` alone (docs/NAS_R2_COPY.md#copy-floor):
   every version list, 0310, two reviews, then `release-nas-pull.sh` and
   `promote-nas-pull.sh --expected-live-version r2-copy-v8-served-copy`. Timing
   (Mooney, 2026-12-02, superseding "once goal 1 reaches 100%"): once the swap
   (#739) has run cleanly for ~30 min, so the 1 TB copy floor is not held back.
   One NAS change at a time.
1. Set `NAS_DELIVERY_SERVE_MODE=check`. The client log line shows served/present/missing.
2. Once SCL's relay and CloudFront exist: set `NAS_DELIVERY_RELAY_ADDR` and
   `NAS_DELIVERY_RELAY_TOKEN`, then `NAS_DELIVERY_SERVE_MODE=serve`.
3. `nas_page.py build --files-base https://<cloudfront host>`. The gate must pass for all 60,757
   files.
4. SCL hosts the folder. stoarama.com's page links to it. R2 copies stay until Deniz approves
   retiring them.

## Physical check and Best-14 raw swaps

The `r2-copy-v8-serve-check` successor to day-accounted checks the exact
live registry's sorted map with the same read-only, no-follow regular-file
open and exact size check used to serve a request. This is user's approved
name-and-size evidence, not a new SHA readback, copy receipt or NAS write.
The report carries one candidate index or typed missing/size mismatch/
unmapped/unreadable outcome per map position. The API recomputes the exact
map and verifies its SHA, generation, count, installed client and freshness.
Identical results deduplicate; only issues, counts and complete-day covers are stored, with time receipts. The NAS stores no
report on disk. A failed report can be resent in memory without rescanning.
Check mode still refuses serving and never starts a tunnel.

Best-14 raw swaps additionally require the newest physical check to be at
most two hours old, for the current public generation pin (the existing GSS roster gates also remain).
Every served file of that recording/day must have a checked joined path;
an unknown or absent day, bad path, different size or missing file keeps
the raw. The server reconstructs days from canonical delivery names (month
week and weekday, not UTC clip time) and the exact ledger recording ID.
The permit also carries every checked day path as a cover, along with the
existing stitched clip covers; the client still re-stats all covers before
unlinks. Never treat a stale copy receipt, a report aggregate or a missing
day as permission. A missing physical-check proof defers a pending swap
at permit time without halting unrelated cleanup. Admission and enable are prospective only. The existing mismatch
halts and all other custody, KE and hold checks are unchanged.

The switch logs typed poll failures with consecutive DNS count, longest
streak and elapsed time since confirmation; recovery logs the observed
streak duration. The independent 600-second serving cutoff does not change.
