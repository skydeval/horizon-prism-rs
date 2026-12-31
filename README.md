# Horizon-Prism-rs

Horizon-Prism-rs is an atproto AppView for a community. It indexes the community's members and the accounts they interact with, and serves the stock `app.bsky.*` API to them, plus the `app.nearhorizon.*` extensions used by the Horizon client. It works alongside the public Bluesky network: what it does not hold, it fetches from other AppViews.

It is a stack you run yourself, not a hosted service. This README calls it Horizon-Prism from here on.

## Features

- **Stock AppView API.** Timelines, threads, profiles, notifications, search, lists, bookmarks and the rest of `app.bsky.*` for members.
- **[Kryphocron](https://github.com/skydeval/kryphocron).** Posts shown to an audience the author picks. See [kryphocron](docs/design/kryphocron.md).
- **Thread Lens.** A thread view that can show replies the ordinary view leaves out. See [Thread Lens](docs/design/thread-lens.md).
- **Refract.** Optional. See [Refract](docs/design/refract.md).
- **[Umbrae](https://github.com/skydeval/umbrae).** Optional. Umbrae posts, communities and private accounts, and Umbrae labelers. See [configuration](docs/configuration.md#umbrae).
- **Member invites.** Optional. Members invite people with codes. See [membership](docs/design/membership.md#invites).
- **Polls and post edits.** Polls with their totals, and the earlier versions of edited posts.
- **Verification badges.** Optional. Badges from the verifiers the operator trusts.
- **Horizon Amp.** Who may use it, music lists synced between a member's devices, and shared songs.
- **Pronouns and plural systems.** Served for any account without sign-in. See [pronouns and plural](docs/design/pronouns-and-plural.md).
- **Community scope.** Indexes members and the accounts they touch, not the whole network. Public indexing can be turned off.
- **Operator tools.** A web admin UI and an `admin` CLI, with bans of accounts, servers and address ranges.

## Requirements

- A Linux host with Docker and Docker Compose.
- A public DNS name for the AppView, with ports 80 and 443 reachable (Caddy obtains the certificate).
- Outbound network access. Horizon-Prism's image is published at `ghcr.io/skydeval/horizon-prism-rs`; the relay sidecar (horizon-firehose) is built from source at a pinned commit.
- Disk for Postgres (set its storage budget in `app.toml`; there is none by default) and about 6 GB of memory for Redis.
- At least one community PDS whose accounts will be members, crawled by the relays.

Building outside Docker needs Rust 1.90 or newer. The code is a Cargo workspace in `horizon-prism-rs/`: the server crate at the top, and the `admin`, `private` and `core` crates in `crates/`.

## Quick start

```sh
cd docker
cp .env.example .env              # set hostname, ACME email, Postgres password
docker compose pull app           # the published image
docker compose build              # the relay sidecars
docker compose run --rm --no-deps app admin keygen   # copy the keys into .env
openssl rand -hex 32              # APP_PRIVATE_CURSOR_KEY_HEX in .env
# add your community PDS hosts to config/app.toml, then:
# set APP_ALLOW_STARTUP_MIGRATE=1 in .env for the first start
docker compose up -d
```

Then close the migration gate, become the operator at `https://<your-host>/admin/setup`, and add members. [docs/running.md](docs/running.md) has every step.

## Documentation

Guides:

- [Running](docs/running.md): deploy, first start, migrations, upgrades, backups, health checks.
- [Configuration](docs/configuration.md): `app.toml`, environment, live settings, optional services.
- [Admin](docs/admin.md): the web admin UI and the `admin` CLI.
- [API](docs/api.md): methods, feature discovery, auth, errors, rate limits.
- [Operations](docs/operations.md): metrics, logs, degraded mode, common issues.

Design: [docs/design/](docs/design/README.md) has one short document per area.

Lexicons for the `app.nearhorizon.*` methods are in [`lexicons/`](lexicons/). The detailed operator runbook is [`docker/README.md`](docker/README.md).

## Background

Horizon-Prism is a spiritual descendant of [Aurora-Prism](https://github.com/dollspace-gay/Aurora-Prism), the TypeScript AppView by Doll (dollspace). skydeval started with a fork of it, then took on the challenge of having the whole thing rebuilt in Rust, with Kryphocron built in and Umbrae added later. This repository is that rebuild. Aurora-Prism is its own project and continues separately.

## How it's built

Horizon-Prism is designed, directed and maintained by skydeval, with AI coding agents writing most of the code. The test suite runs in CI against real Postgres and Redis.

## License

[MPL-2.0](LICENSE).

Prism began from a fork of Aurora-Prism, and parts may derive from it. Its licence, and those of the projects used as references, are in [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md).

The admin UI's bundled fonts (Atkinson Hyperlegible, JetBrains Mono, IBM Plex Sans and IBM Plex Mono) are under the SIL Open Font License 1.1; each licence file sits beside them in `horizon-prism-rs/crates/admin/src/admin/static/fonts/`.
