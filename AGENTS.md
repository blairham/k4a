# AGENTS.md — k4a

Guidance for AI coding agents (Claude Code, Cursor, Copilot, Codex, OpenCode, …) working in this repository. This is the **cross-tool single source of truth** — `CLAUDE.md` imports it, and other tools read this file directly.

## Project Overview

**k4a** is an interactive terminal UI for Kafka clusters — like k9s, but for Kafka — plus headless subcommands for the same operations. Built with Charm (bubbletea, bubbles, lipgloss) on franz-go. Connects over plaintext, TLS, SASL (SCRAM-SHA-512/256, PLAIN, OAUTHBEARER; over TLS, or without it by explicit `--no-tls`), mTLS and MSK IAM.

Two optional daemons share one search index across a team: **`k4a-index`** tails an allowlisted set of topics and answers coverage-reporting searches over gRPC, and **`k4a-mcp`** puts a Model Context Protocol server in front of it. Both ship as container images with Helm charts; the CLI ships as release archives and a Homebrew formula.

- Module: `github.com/blairham/k4a`; Apache-2.0 with a CLA (`CLA.md`).
- Go 1.27 (`go.mod`'s `go` directive and `.tool-versions` must match exactly).

## Quick Reference

```bash
make build        # dist/k4a, dist/k4a-index, dist/k4a-mcp
make install      # build k4a and copy it to ~/.local/bin
make test         # go test -race ./... (no Kafka needed)
make vet          # go vet ./...
make fmt          # gofumpt (the commit hook also runs the configured formatters)
make proto        # regenerate internal/indexwire/indexv1 from proto/ (pinned buf + plugins)
make check-proto  # fail if the generated gRPC code is stale
make helm-lint    # lint and render charts/k4a-index and charts/k4a-mcp
make docker-build # both images from source (targets index and mcp)
make fuzz         # each fuzz target for FUZZTIME (default 30s)
make screenshots  # re-render docs/images with VHS against hack/demo's seeded fake cluster
```

There is **no `lint` target**: golangci-lint runs as the pre-commit hook and in CI's Pre-commit job, never by hand. `make check` is what CI runs; push and read CI rather than running it locally.

## Project Structure

```
main.go              # `go install github.com/blairham/k4a@latest` / `go run .` — delegates to internal/app
cmd/
  k4a/               # Canonical CLI/TUI entry point (the release archives)
  k4a-index/         # Shared index daemon (gRPC): server, follow-set manager,
                     # tail workers, the --allow policy
  k4a-mcp/           # MCP server over the daemon (streamable HTTP)
internal/
  app/               # The one subcommand table (hashicorp/cli), shared by both entry points
  awscreds/          # AWS shared-config loading for a named profile + the SSO login hint
  command/           # CLI commands (see the subcommand list below)
  config/            # Config file loading (~/.k4a/config.yaml, kubeconfig-style)
  kafka/             # Kafka client: auth/TLS, metadata, offsets, consumer, admin, deep search
  jsonpath/          # JSON-path predicates for deep search (jq subset) + index field terms
  index/             # Local Bleve index: indexer, analyzer, query/coverage, pattern rewrite,
                     # async intake, catch-up backfill, inventory
  endpointauth/      # TLS/mTLS + bearer-token auth for the k4a-index and k4a-mcp
                     # listeners and the clients that dial them, and per-caller
                     # authorization (--authz-policy, authz.go)
  indexwire/         # gRPC contract for the shared index (generated indexv1 + conversions)
  remoteindex/       # Client backend that dials a shared k4a-index daemon
  schemareg/         # Confluent Schema Registry client + Avro/Protobuf/JSON-Schema decoding
  secrets/           # OS keychain Store (go-keyring) + an in-memory one for tests
  searchcache/       # On-disk query-result cache (Tier 2) + the search wrapper
  searchcli/         # Shared search-summary shape (CLI `--format summary` + MCP)
  archive/           # Archive search: S3-sink tables queried with Athena (Tier 6),
                     # behind AthenaAPI/S3API interfaces
  state/             # ~/.k4a state root: tiers, envelopes, advisory file lock, session
  timebound/         # Search time bounds (24h / 7d / 2w / RFC3339) for every surface
  upgrade/           # Self-upgrade (`k4a upgrade`, `:upgrade`)
  version/           # Version/commit/date resolution (ldflags → build info)
  tui/               # Root bubbletea app model
    style/           # Colors, styles, view types
    views/           # Topics, TopicDetail, Groups, GroupDetail, Cluster, Messages,
                     # MessageDetail, Search, Produce, CreateTopic, CreateACL,
                     # Context, ACLs, TopicConfig, ResetOffsets, BrokerDetail, Quotas
proto/               # Protobuf source for internal/indexwire/indexv1 (buf)
schemas/             # Example `k4a produce --schema` files
charts/              # Helm charts: k4a-index, k4a-mcp
docs/                # architecture/ and design/ — read before changing an area;
                     # images/ (README screenshots) and demo/screenshots.tape
hack/demo/           # Seeded in-process kfake cluster for `make screenshots`
Dockerfile           # Targets `index` and `mcp` (from source) and `*-release` (GoReleaser)
```

### Subcommands (`internal/app/app.go`)

`ui` (default), `produce`, `consume`, `verify`, `login`, `create-topic`,
`create-acl`, `delete-topic`, `describe-topic`, `describe-partitions`,
`topic-size`, `list-topics`,
`add-partitions`, `purge-topic`, `list-acls`, `delete-acl`, `list-groups`,
`describe-group`, `reset-offsets`, `delete-offsets`, `delete-group`,
`describe-broker-config`, `alter-config`, `alter-replication`, `contexts`,
`use-context`, `set-credential`, `delete-credential`, `version`, `upgrade`, `state`, `index`, `config`, `search`,
`mcp`. Every TUI operation has a headless command (#52).

Headless commands are flat `verb-noun` names (no `groups list` subcommand
tree), and the ones that print records take `--format text|json`
(`FormatFlag`, `internal/command/cli_common.go`); the older `describe-topic`
and `topic-size` keep their `--json`. Every mutating command calls
`checkWritable` (`ui.readonly`) first; the destructive ones then confirm
unless `--yes` (`guardMutation`, `internal/command/group_admin.go`), and
refuse a non-terminal stdin without it.

An unrecognized first argument is treated as flags for `ui`, so `k4a --context
staging` still opens the TUI.

## Views

- **Topics** — list with partitions, replication, out-of-sync, message counts
- **Topic Detail** — summary cards + partition table with offsets
- **Topic Config** — editable topic configuration with default toggle
- **Groups** — consumer groups with state, members, topics, lag, coordinator
- **Group Detail** — per-partition committed offset, high watermark, and lag
- **Cluster** — broker list with controller indicator
- **Broker Detail** — broker configuration with default/read-only/sensitive flags
- **Messages** — live message tail (newest first) with follow mode
- **Message Detail** — sticky metadata/header cards + scrollable pretty-printed JSON
- **ACLs** — access control list bindings with create/edit/delete
- **Client Quotas** — `:quotas`; client quotas per entity with add/edit/remove
- **Search** — streamed matches from a whole-topic search (`s` in Messages, `:search`),
  or from every topic a glob selects (`:search orders.*`); keeps running in
  the background when you leave it
- **Context** — context selector for switching clusters
- **Produce** — generated or custom (value, key, headers) messages with progress tracking
- **Create Topic** — topic creation form (name, partitions, replication)
- **Create ACL** — ACL binding creation form
- **Reset Offsets** — consumer group offset reset (earliest/latest/specific/shift)
- **Help** — `?` toggles the shortcut overlay for the active view

## Navigation

### Tab Switching

- `1` Topics, `2` Groups, `3` Cluster, `4` ACLs

### Global Keys

- `j`/`k` navigate, `enter` drill in, `esc` back
- `/` filter (regex, only where it filters — see Filter System), `:` command mode, `?` help
- `r` refresh (not in Messages, Message Detail, Search or the forms), `ctrl+c` quit
- `g`/`G` top/bottom, `ctrl+f`/`ctrl+b` (or `PgDn`/`PgUp`) page navigation

**Keys are declared once, in `internal/tui/bindings.go`** (`viewBindings`):
every binding is in that view's `?` overlay, the `hint` ones also in its hint
bar, and the global keys are added only where they work (`filterViews`,
`noRefreshViews`, `formViews`). `TestBindingsAreHandled` fails when a listed
key does nothing in its view, `TestHandledKeysAreBound` when a view acts on a
key that is not listed, and `TestKnownCommandsDispatch` when `:` autocomplete
and `dispatchCommand` disagree. Add a key to the view and to `viewBindings` in
the same change.

### Topics View

- `enter` — tail messages from topic
- `o` — topic overview (partitions, replication, retention)
- `p` — produce messages
- `c` — create new topic
- `i` — toggle internal topics visibility
- `ctrl+d` — delete topic (with confirmation)

### Topic Detail View

- `m` — view messages
- `e` — edit topic configuration
- `p` — increase partition count
- `R` — change replication factor
- `a` — reassign the selected partition: `kafka.ParseReplicaList`, a y/n,
  then `kafka.Client.ReassignPartition` (AlterPartitionAssignments; every
  broker must exist; an empty list cancels). Progress comes from
  `ListPartitionReassignments` in `FetchTopicDetail` (`PartitionInfo.Adding`
  / `Removing`, `TopicDetail.Reassigning`), best effort, on the 2s refresh
- `ctrl+d` — purge messages (set retention: `1h`, `1d`, `0` for all, suffix `!` for permanent)

### Groups View

- `enter` — view group detail (per-partition lag)
- `ctrl+d` — delete consumer group

### Group Detail View

- `R` — reset offsets (form: topic, mode, value)
- `:reset` — delete selected offset

### Messages View

- `enter` — view full message detail
- `s` — **search the whole topic** (opens the search form). Saving a single
  message lives in Message Detail, also on `s`, after `enter`.
- `f` — toggle follow mode (auto-scroll); `g` jump to newest + resume follow
- `o` — jump to topic overview
- `t` — seek (`MessagesView.SeekTo`, `kafka.Client.ConsumeSeek`): an
  offset, a time (`1h`, RFC3339), `b` or `live`. A seeked view keeps the
  first 1000 records after the point instead of the newest, and drops
  records from the replaced consumer by generation
- `p` / `P` — cycle the partition filter forward / backward; `a` clears it
- `h` / `l` — scroll the table horizontally / pan the value column
- `ctrl+d` — purge the topic (the same retention prompt as Topic Detail)
- `x` — raw / schema-registry decoded keys and values (advertised only with a
  registry configured)
- `c` / `K` / `C` — copy the selected row's value / key / whole record as JSON
- `e` — export the rows as shown (partition and `/` filters applied) to JSONL

### Message Detail View

- `s` — save message to file (JSON)
- `c` / `K` / `C` — copy the value / key / whole record as JSON
- `n` / `N` — next / previous message in the list it was opened from
- `ctrl+f` / `ctrl+b` — page the body
- `x` — raw / decoded; the cards show the key and value schema or the reason
  a framed payload was not decoded

Copy and export take what is on screen, decoded or raw, and say which. Copy
(`internal/tui/clipboard.go`, `clipboard_native.go`) follows `ui.clipboard`:
`auto` (default) runs a native tool on a local session — `pbcopy`, else
`wl-copy` under Wayland, `xclip` / `xsel` under X, found at runtime — and
sends OSC 52 over SSH (`SSH_CONNECTION` / `SSH_TTY`), where only the
terminal reaches the user's clipboard; `osc52` and `native` force one, and a
tool that fails or is missing falls back to OSC 52. Under tmux OSC 52 is
also sent through the DCS passthrough. The command runner is a field so
tests never touch the real clipboard (`fakeClipboard`). Export (`internal/tui/export.go`)
writes one JSON record per line with topic, partition, offset, timestamp,
key, value, headers and a `decoding` block, never under `~/.k4a`, and asks
before overwriting.

### Search View

- `enter` — view the matched message
- `s` — edit the query; `R` — re-run it. Both restart the same view
  (`SearchView.Rerun`) instead of stacking a new one
- `/` — filter the matches locally (key/value); enter, export and
  Message Detail's n/N follow the filtered list
- `e` — export the matches so far (as filtered) to JSONL
- `c` / `K` / `C` — copy the selected match's value / key / whole record as
  JSON (the same copy action as Messages)
- `x` — stop the running scan (`SearchView.Cancel`); the matches stay,
  marked partial
- Leaving the view does not stop the scan: messages are routed to the
  Search view wherever the user is (`App.updateSearch`), the status bar shows
  its progress (`backgroundSearchStatus`), and it flashes when it ends.
  `:results` reopens it, `:search-stop` stops it. One search at a time: a new
  one, a context switch or quitting cancels the old (`App.stopSearch`). Scan
  IDs are unique across views (`nextScanID`)
- A glob topic (`kafka.IsTopicGlob`) is resolved by `kafka.Client.ResolveTopics`
  and searched by `kafka.SearchTopics` (`views/search_topics.go`): a TOPIC
  column, and a per-topic coverage line. The whole answer is complete only if
  every topic is

### ACLs View

- `a` — create new ACL binding
- `e` — edit the selected binding (`NewEditACLView`): Kafka has no ACL
  update, so after a y/n it is `kafka.Client.ReplaceACL` — create the new
  binding, then delete the old, so a failure leaves both rather than neither
- `ctrl+d` — delete selected ACL

### Client Quotas View (`:quotas`)

- `enter` — edit the value (empty removes); `a` — add (`ENTITY KEY=VALUE`,
  `kafka.ParseQuotaEntity`); `ctrl+d` — remove. Each asks y/n, then
  `kafka.Client.AlterClientQuota`
- ACLs and Client Quotas are built on first switch (`lazyTopLevelViews`,
  `internal/tui/quotas.go`); `TestTopLevelViewsExist` checks every tab key
  and view command reaches a view

### Cluster View

- `enter` — view broker detail/configuration

### Broker Detail / Topic Config

- `d` — toggle showing default configurations
- `enter` — edit config value. In Broker Detail it sets a per-broker dynamic
  override (`kafka.Client.AlterBrokerConfig`, IncrementalAlterConfigs) after a
  y/n confirmation; an empty value removes the override. Sensitive entries are
  not editable

### Context View

- `enter` — switch to selected context

### Form Views (Produce, Create Topic, Create ACL, Reset Offsets)

- `tab`/`shift+tab` — next/previous field
- `enter` — submit form
- `esc` — cancel
- Every other key goes to the field being edited (#65), so the hint bar
  offers no tab, help or command keys there

## Command Mode

Enter with `:`, supports autocomplete:

```
:q, :q!, :quit, :exit          Quit
:topics, :groups, :cluster     Switch views (also :topic, :group, :brokers)
:acls                          Switch to ACLs view
:quotas                        Switch to Client Quotas view
:context, :ctx                 Open context selector
:produce [TOPIC]               Produce messages
:create-topic, :ct             Create topic
:create-acl, :acl              Create ACL
:reset                         Delete selected offset (Group Detail)
:reconnect                     Reload credentials / re-auth
:search, :s [TOPIC|GLOB]       Open search for the current topic, or a named one / a glob
:results                       Show the last search's results (running or finished)
:search-stop                   Stop the background search
:upgrade                       Upgrade k4a and restart
:logo, :logoless               Toggle ASCII logo (in-memory; not persisted)
```

## Filter System

- `/pattern` — case-insensitive regex filter across visible columns
- `!/pattern` or `/!pattern` — negated filter (exclude matches)
- Invalid regex falls back to literal match
- Available in: Topics, Groups, Messages, ACLs, TopicConfig, BrokerDetail, Search, Quotas

## CLI Flags

```
Connection:
  -c, --context NAME      Named context from config (-c in the TUI only)
      --config FILE       Config file path (default: ~/.k4a/config.yaml)
  -b, --brokers BROKERS   Bootstrap servers (comma-separated)
  -a, --auth METHOD       Auth: plaintext, tls, scram, scram-sha-256, plain,
                          oauthbearer, mtls, iam

SASL (scram, scram-sha-256, plain):
      --username USER     SASL username        (env: KAFKA_USERNAME)
      --password PASS     SASL password        (env: KAFKA_PASSWORD)
      --no-tls            Run a SASL method without TLS (SASL_PLAINTEXT);
                          credentials cross the network in cleartext

OAUTHBEARER (one source):
      --oauth-token TOKEN        Static token          (env: KAFKA_OAUTH_TOKEN)
      --oauth-token-file FILE    Token file, re-read   (env: KAFKA_OAUTH_TOKEN_FILE)
      --oauth-token-url URL      Client-credentials endpoint (env: KAFKA_OAUTH_TOKEN_URL)
      --oauth-client-id ID       Client ID             (env: KAFKA_OAUTH_CLIENT_ID)
      --oauth-client-secret S    Client secret         (env: KAFKA_OAUTH_CLIENT_SECRET)
      --oauth-scopes A,B         Scopes                (env: KAFKA_OAUTH_SCOPES)
      --oauth-issuer URL         OIDC issuer: log in interactively (env: KAFKA_OAUTH_ISSUER)
      --oauth-flow FLOW          client-credentials, device (issuer default) or browser
      --oauth-redirect-port N    Fixed loopback port for the browser flow
      --oauth-extensions K=V,..  SASL extensions       (env: KAFKA_OAUTH_EXTENSIONS)
      --oauth-authzid ID         Authorization ID      (env: KAFKA_OAUTH_AUTHZID)

mTLS:
      --cert FILE         Client certificate   (env: KAFKA_TLS_CERT)
      --key FILE          Client private key    (env: KAFKA_TLS_KEY)
      --ca FILE           CA certificate        (env: KAFKA_TLS_CA)

IAM:
  -r, --region REGION     AWS region            (env: AWS_REGION, default: profile region, else us-east-1)
  -p, --profile PROFILE   AWS profile           (env: AWS_PROFILE)

Display:
  -k, --insecure          Skip TLS verification
      --logoless          Hide ASCII logo from header
      --readonly          Disable all mutating operations (read-only mode)
```

The headless subcommands share a `ConnectionFlags` struct
(`internal/command/flags.go`): the connection flags above, with `--context`
but no `-c` (`produce` uses `-c` for `--count`), plus the shared-index flags,
which `search` and `mcp` use:

```
      --index-endpoint HOST:PORT  Shared k4a-index daemon; overrides the
                                  context   (env: K4A_INDEX_ENDPOINT)
      --index-insecure            Dial the shared index over plaintext gRPC
      --index-ca / --index-cert / --index-key   TLS and mTLS to the daemon
      --index-token-file FILE     Bearer token file (K4A_INDEX_TOKEN applies to a context's endpoint only)
```

They fall back to the resolved context's `index-*` fields, except that a
`--index-endpoint` takes no credential from the context (its token belongs to
the context's daemon). A token is never sent over plaintext
(`internal/endpointauth`).
Config-resolution failures deliberately degrade to "no endpoint": a missing or
broken config must never turn a search into a hard error over an optional
accelerator.

When `--context` or `--brokers` is provided, the context selector is skipped on startup.

## Config File

`~/.k4a/config.yaml` — kubeconfig-style with named contexts:

```yaml
current-context: staging
contexts:
  staging:
    ssm-brokers: /my-cluster/msk-brokers
    auth: iam
    region: us-east-1
    profile: Staging/AdministratorAccess
  production:
    brokers: broker1:9098,broker2:9098
    auth: iam
    region: us-east-1
    profile: Production/ReadOnlyAccess
    insecure: false            # per-context skip-TLS-verify (the -k equivalent)
    index-endpoint: k4a-index.example.com:9500
    index-insecure: true       # plaintext gRPC to the shared index
ui:
  logoless: true    # Hide ASCII logo (like k9s ui.logoless)
  readonly: false   # true blocks every mutating operation
  clipboard: auto   # auto | osc52 | native — how TUI copy reaches the clipboard
index:
  enabled: false    # true opts in to the local Tier 3 rolling index
```

Full context field set (`internal/config.Context`): `brokers`, `ssm-brokers`,
`auth`, `region`, `profile`, `username`, `password`, `cert`, `key`, `ca`,
`insecure`, `no-tls`, `oauth-token`, `oauth-token-file`, `oauth-token-url`,
`oauth-client-id`, `oauth-client-secret`, `oauth-scopes`, `oauth-issuer`,
`oauth-flow`, `oauth-redirect-port`, `oauth-extensions`, `oauth-authzid`,
`index-endpoint`, `index-insecure`, `index-ca`, `index-cert`, `index-key`,
`index-token`, the
nested `keychain:` block (`password`, `oauth-token`, `oauth-client-secret`:
OS keychain accounts under service `k4a`, written by `k4a set-credential
CONTEXT [--field F]` and removed by `delete-credential`), the
nested `schema-registry:` block (`url`, `username`, `password`, `token`, `ca`),
overridden by `--schema-registry-*` on `ui`, `consume`, `search`, `mcp` and
`k4a-index` (see `docs/design/schema-registry.md`). With a registry, search
matches decoded text, and an index serves only a search that decodes with
the same registry identity (`Bookkeeper.Decoder`, `Coverage.decoder`).
The nested `archive:` block (`profile`, `region`, `workgroup`,
`output-location`, `catalog`, `confirm-bytes`, `max-bytes`, `topics.<topic>`)
is read only by `k4a search --archive` (see `docs/design/archive-search.md`).

The two non-context blocks are also CLI-writable: `k4a config
show|path|get <key>|set <key> <value>` over `ui.logoless`, `ui.readonly`,
`ui.clipboard`, `index.enabled`.

SSM parameter resolution for broker endpoints. Env var expansion: `brokers`
expands `$VAR` anywhere; credentials, cert paths and other string flags only
when the whole value is `$VAR` or `${VAR}` (see `docs/design/contexts.md`).

**AWS profiles are resolved in-process** — a context's `profile:` (or `-p`) goes to `internal/awscreds`, which loads it through the AWS SDK's shared config, so an SSO session or a `credential_process` (granted, aws-vault, …) works without wrapping `k4a` in `assume --exec` or `aws-vault exec`; an ambient session still works as the default chain. The SSM broker lookup in `internal/config` reports an expired session with the command that renews it (`awscreds.LoginHint`); the MSK IAM signer in `internal/kafka/auth.go` loads credentials lazily on the first handshake, so a lapsed session surfaces as a connection error. See `docs/design/auth.md`.

## Code Conventions

- Formatting and lint run as **pre-commit hooks**, never by hand (see the
  workspace `AGENTS.md`). golangci-lint v2 is pinned in go.mod's `tool` block
  and in `.pre-commit-config.yaml`; move the two together. Every linter in
  `.golangci.yml` is on, including goconst, gocritic, gocognit and funlen
  (gocognit is the complexity linter; gocyclo is not run): split a function
  that crosses a complexity or length threshold rather than raising the
  threshold, and keep `//nolint` for flat dispatch switches, with the reason
  on the directive.
- **Formatter**: gofumpt via `go tool gofumpt`; golines at 120 columns; gci
  import groups (standard, default, `prefix(github.com/blairham/k4a)`).
- **Struct layout**: fieldalignment-optimized (govet). Its fix reorders fields
  and can drop field comments — check them after the hook runs.
- Every hand-written `.go` file starts with the two-line SPDX header
  (`SPDX-FileCopyrightText: 2026 Blair Hamilton` /
  `SPDX-License-Identifier: Apache-2.0`); `check-license-headers` enforces it.
  The generated `*.pb.go` files carry it from `proto/indexv1/index.proto`.
- **Never hand-edit `internal/indexwire/indexv1/*.pb.go`.** Change the proto,
  run `make proto` and commit both; CI's `make check-proto` fails on stale
  output.
- **Nothing secret reaches logs, `~/.k4a` or an index**, `k4a-index`
  never follows or serves a topic outside `--allow`, and under
  `--authz-policy` neither daemon serves or follows a topic the caller's
  entries do not grant. `SECURITY.md` states the
  trust model — keep it true when behavior changes.
- **Read the owning `docs/design/*.md` before changing an area**, and update
  it in the same change when the change makes it stale.
- **Comments are short and explain why, not what.** American English spelling.

## Architecture Notes

- **Batched DescribeGroups**: Consumer groups are described through franz-go's `kadm.DescribeGroups` in one batched call per refresh (`internal/kafka/client.go`), not per group — see [`docs/design/async-enrichment.md`](docs/design/async-enrichment.md).
- **Async enrichment pattern**: Expensive data (topic message counts, group lag/coordinator) is fetched asynchronously after the initial metadata load, following the `TopicCountsMsg` / `GroupEnrichmentMsg` pattern. Data is preserved across 2-second refresh cycles.
- **Batched ListOffsets**: High watermarks for lag calculation use a single batched `ListOffsets` call instead of per-partition TCP dials.
- **The index is an accelerator, never the source of truth.** `internal/index/pattern.go` decides whether a regex can be answered from analyzed terms with full recall; anything it cannot prove goes to a scan. `isTokenRune` asks the index's own tokenizer rather than modeling UAX#29, and text fields use `textAnalyzer` (`internal/index/analyzer.go`): Bleve's standard analyzer with a lowercase filter that does not corrupt terms. A change to the analyzer bumps `SchemaVersion`, which rebuilds existing indexes.
- **Coverage parity**: `internal/indexwire` round-trips exactly the fields `Bookkeeper.CanServe` reads, so a client makes the same index-vs-scan decision against a daemon's coverage as against its local index. That includes the decoder identity: the scan and the indexer decode framed records with the same `kafka.RecordDecoder`, and an index built with another decoder (or none) never serves the search.

## CI/CD

- **Shared baseline.** CI, release and the synced config files come from
  [blairham/.github](https://github.com/blairham/.github), pinned by commit
  SHA. `.golangci.yml`, `.editorconfig`, `.pre-commit-config.yaml`,
  `.yamllint.yml`, `.gitleaks.toml`, `.github/dependabot.yml`,
  `.github/CODEOWNERS`, `scorecard.yml` and `codeql.yml` are rendered there
  by `make sync REPO=k4a DIR=<checkout>`: change them in blairham/.github,
  not here, or the weekly drift check reports it. k4a has no overrides; a
  lint finding is fixed in the code, not excluded.
- `.github/workflows/ci.yml` — the required checks: **CI / Pre-commit**,
  **CI / Detect changed files** (skips the code jobs for prose-only PRs
  without leaving a check pending) and **CI / Build and test
  (ubuntu-latest)** (`make build`, `make check-proto`, `go vet`,
  `go test -race`), all from `go-ci.yml`, which also fuzzes on main and
  weekly; **Image / Build image** (`go-image.yml` with `builder:
  goreleaser`: the release's own snapshot, so both `*-release` images
  exactly as a tag would push them, publishing and signing nothing); and
  this repository's own **Helm chart** (`make helm-lint`, which also
  proves `charts/k4a-index` still refuses to render without an
  allowlist). The from-source `index` and `mcp` targets (`make
  docker-build`) are built by **Image from source**, which is not
  required and runs only on pull requests that change the Dockerfile and
  weekly: their Go base comes from public.ecr.aws, whose anonymous pulls
  from GitHub's shared runner addresses get 429s. `codeql.yml` (security-extended, required as **Analyze**) and
  `scorecard.yml` run alongside. Every action is pinned by commit SHA with a
  `# vX.Y.Z` comment; Dependabot moves the pins, the Go modules (aws-sdk,
  franz-go, Charm and gRPC as groups) and the Dockerfile bases.
- **Every pull request title is a Conventional Commit** (`feat:` minor,
  `fix:` patch, `!` breaking — minor before 1.0; `docs:`/`ci:`/`build:`/
  `refactor:`/`test:`/`chore:`/`style:` for nothing a user can see): the
  required **PR title** check (`pr-title.yml`) fails anything else, and the
  repository squash-merges with the title as the commit subject, so the title
  *is* the changelog entry and the bump. See `CONTRIBUTING.md`.
- **Merging release-please's release PR is what publishes.**
  `release-please.yml` (on a GitHub App's token: `RELEASE_APP_CLIENT_ID`
  variable, `RELEASE_APP_PRIVATE_KEY` secret — a PR opened with
  `GITHUB_TOKEN` never triggers the required checks) keeps one release PR
  open with the next version, its `CHANGELOG.md` section and both charts'
  `version`/`appVersion` (the `x-release-please-version` lines;
  `release-please-config.json`, `.release-please-manifest.json`). Never tag
  by hand or edit the manifest. When it merges, release-please tags `vX.Y.Z`
  and calls `release.yml` and `chart.yml`. `release.yml` calls
  `go-release.yml`, which runs GoReleaser to publish `k4a` archives for
  Linux, macOS and Windows (amd64, arm64), a cosign-signed `checksums.txt`,
  SLSA provenance for the archives, the `k4a` formula (a source build plus
  bottles of the release binaries, `homebrew_bottles`, from the
  blairham/goreleaser release `go-release.yml` installs) in
  `blairham/homebrew-tap`, pushed with a token `go-release.yml` mints from
  the release app (`release.yml` passes `RELEASE_APP_CLIENT_ID` and
  `RELEASE_APP_PRIVATE_KEY`), and the multi-arch images
  `ghcr.io/blairham/k4a-index` and `ghcr.io/blairham/k4a-mcp`, each signed
  and attested. The notes are the tag's `CHANGELOG.md` section. The release
  refuses to publish when the CHANGELOG has no section for the tag or either
  chart's `appVersion` does not match it. `gh workflow run release.yml -f
  dry-run=true` builds it all as a snapshot and publishes nothing.
- `chart.yml` (`go-chart.yml`) pushes `k4a-index` and `k4a-mcp` to
  `oci://ghcr.io/blairham/charts/...` and signs each by digest; it refuses
  unless both `version` and `appVersion` in each `Chart.yaml` match the tag.
  Rerun it alone with `gh workflow run chart.yml -f tag=<tag>`.
- The go-vulncheck commit hook fails a commit whose module graph reaches a
  known vulnerability. `osv-scanner.toml` (read by osv-scanner and Scorecard's
  Vulnerabilities check) ignores only GO-2026-5932, the blanket x/crypto/openpgp
  advisory with no fixed version, which nothing here imports. Every entry states
  its evidence; before adding one, prefer dropping the dependency (as #17 did
  for go-selfupdate).

## Key Dependencies

- `twmb/franz-go` — Pure Go Kafka client (`kgo`/`kadm`/`kmsg`; no CGO), including its SASL (SCRAM, PLAIN, OAUTHBEARER) and MSK IAM mechanisms
- `golang.org/x/oauth2` — the OAUTHBEARER client-credentials grant (`internal/kafka/oauth.go`) and the interactive OIDC device and browser (PKCE) logins with refresh (`internal/kafka/oidc.go`, `k4a login`)
- `aws-sdk-go-v2` — AWS shared config and credentials for IAM auth, SSM parameter resolution, and Athena + S3 for archive search (`internal/archive`)
- `blevesearch/bleve/v2` — the local and shared index (scorch, pure Go)
- `google.golang.org/grpc` + `protobuf` — the k4a-index wire contract (and its `grpc.health.v1` service)
- `prometheus/client_golang` — k4a-index's `/metrics` on the admin port (`cmd/k4a-index/metrics.go`)
- `modelcontextprotocol/go-sdk` — `k4a mcp` (stdio) and `k4a-mcp` (HTTP)
- `blairham/tuikit` — Shared Charm TUI widgets
- `charm.land/bubbletea`, `bubbles`, `lipgloss`, `huh` — TUI framework, components, styling, forms
- `jessevdk/go-flags` — CLI flag parsing; `hashicorp/cli` — subcommand framework
- `twmb/franz-go/pkg/sr`, `linkedin/goavro/v2`, `bufbuild/protocompile` — Schema Registry client, Avro decoding, Protobuf schema compilation (`internal/schemareg`; see `docs/design/schema-registry.md`)
- `zalando/go-keyring` — OS keychain for context secrets (`internal/secrets`); tests use `secrets.NewMemory`, never the real keychain
- `golang.org/x/mod/semver` — version comparison for `k4a upgrade`, which is otherwise standard library (`internal/upgrade/release.go`)

## Testing

- `go test -race ./...` needs no Kafka or network: Kafka-facing code is
  tested against franz-go's in-process fakes and pure functions, the index
  against real Bleve indexes in `t.TempDir()`. Tests never touch real user
  state — redirect `~/.k4a` with `t.TempDir()` + `t.Setenv`. The keychain is
  injected: `internal/command`'s `TestMain` swaps `secretStore` for a
  `secrets.Memory` and stubs the password prompt, and the TUI has no store
  unless a test sets one.
- **Fuzz** targets on input that arrives from outside the process:
  `FuzzIndexablePattern` (`internal/index/pattern_fuzz_test.go`; a search
  pattern from the CLI, MCP or a k4a-index client must never be served from
  the index unless every match is found, checked against the index's real
  analyzer), `FuzzParseDuration` / `FuzzParse` (`internal/timebound`; time
  bounds must be non-negative and exact), `FuzzParseTopicSchema`
  (`internal/kafka/schema_fuzz_test.go`; a schema that loads must produce)
  `FuzzParseWire` (`internal/schemareg/wire_fuzz_test.go`; the Confluent
  wire-format header, Protobuf message-index path and Confluent 8
  schema-ID header of any record bytes, checked against franz-go's own
  decoder), and `FuzzParsePath`
  (`internal/jsonpath`; a JSON-path predicate's canonical form, which the
  search cache keys on, must re-parse to itself and match the same records),
  and `FuzzTerms` (`internal/jsonpath`; a document an equality predicate
  matches must carry that predicate's field term, or the index would miss
  it; it found that rendering a number in decimal hangs on a huge exponent).
  Before the first release they found a recall gap for Katakana, Thai, İ and
  fold-equivalent letters, Bleve corrupting terms that contain İ, K, Å or Ω,
  overflowing and negative lookbacks, and a schema with an empty sample that
  crashed `produce`; their inputs stay as seeds. `make fuzz` runs them.
- Every bug fix comes with the test that would have caught it.

## Documentation

See [`docs/README.md`](docs/README.md) for the layout: `docs/architecture/` (cross-cutting overview — the layers, data-flow patterns, what's out of scope) and `docs/design/` (per-subsystem living docs, each with a `Status:` + `Code:` header pointing at the implementation). Read the relevant doc before changing the area it covers — they capture trade-offs, prior incidents, and constraints that aren't visible from the source. When a change makes a doc stale, update it in the same commit; don't defer.
