# macOS distribution and signing

macOS builds follow path B: source installation with a local signing identity is
the primary route, and GitHub Releases carries ad-hoc signed, unnotarized
archives for users without a toolchain.

## Source build and local identity

Run these steps from the checkout:

```sh
git clone https://github.com/gongshangzheng/torcho-core.git
cd torcho-core
git submodule update --init --depth 1
bash scripts/setup-codesign-cert.sh
bash scripts/install-local.sh
```

`scripts/setup-codesign-cert.sh` creates and trusts a self-signed local identity
named `Torcho Local Dev` in the login keychain. Set `TORCHO_CODESIGN_IDENTITY`
to another name when needed. The script reuses an identity that already exists
without importing or trusting a new certificate.

`scripts/install-local.sh` builds `herdr-core` and `torcho`, assembles
`Torcho Core.app` with `scripts/mac-bundle`, signs the bundle and executables with
`scripts/mac-sign`, archives the previous installation for rollback, links `hc`
and `torcho` into `~/.local/bin` (or `HC_INSTALL_DIR`), adds a `herdr-core`
link to the active bundle when that entry is absent, and restarts the core
unless `HC_INSTALL_NO_RESTART=1` is set. An existing `herdr-core` file or link
is left unchanged with a notice. The script runs the
installed `torcho config skill install --global` and `torcho config skill check --global`
against `$HOME/.agents/skills/torcho`; `HC_INSTALL_NO_SKILL=1` skips both calls
and prints a notice. Skill steps execute the installed copy, which avoids
raising a macOS TCC prompt from the build output directory.

The stable local identity lets macOS keep privacy grants (TCC) across rebuilds.
Source-installed files carry no quarantine attribute.

## Prebuilt archives from GitHub Releases

Each macOS archive holds `Torcho Core.app`, the root standalone `herdr-core`
kept for older updaters, top-level `torcho`, `LICENSE`, and
`THIRD-PARTY-NOTICES`. The workflow signs the bundle and both executables with
ad-hoc signing (`scripts/mac-sign` without Apple credentials) and skips
notarization when the notary secrets are absent. Verification tests check that
an ad-hoc bundle passes `codesign --verify --strict` and reports identifier
`dev.herdr.core`.

A browser download carries the quarantine attribute. Remove it before launching
the extracted bundle:

```sh
xattr -dr com.apple.quarantine "/path/to/Torcho Core.app"
xattr -dr com.apple.quarantine "/path/to/herdr-core"
xattr -dr com.apple.quarantine "/path/to/torcho"
```

Pass each path that exists for the archive you downloaded. The public install
script (`distribution/install.sh`) verifies the bundle seal and identifier
`dev.herdr.core` with the system `codesign` before installing the bundle under
`$HOME/.local/share/torcho-core/active/Torcho Core.app`, and links `hc` and
`torcho` into `~/.local/bin`. It also creates a `herdr-core` link there when
that entry is absent; an existing `herdr-core` file or link is left unchanged
with a notice.

Ad-hoc signatures change with each release, so macOS may ask for privacy access
again after an upgrade. To keep grants stable, use the source build route above,
or extract the archive and re-sign locally with your own identity:

```sh
bash scripts/mac-sign "/path/to/Torcho Core.app"
bash scripts/mac-sign "/path/to/herdr-core"
bash scripts/mac-sign "/path/to/torcho"
```

`scripts/mac-sign` prefers the local identity from `TORCHO_CODESIGN_IDENTITY`
(default `Torcho Local Dev`) when `APPLE_CERTIFICATE_P12` is unset, and falls
back to ad-hoc signing when the identity is missing. Review or reset privacy
grants under System Settings, Privacy & Security.

## Bundle identity and behavior

The signature uses the stable identifier `dev.herdr.core`. The executable has a
bound Info.plist naming **Torcho Core** and explaining privacy requests made by
terminal programs. Existing grants on the previous desktop application do not transfer. Grants to ad-hoc
builds may need to be granted again after an upgrade. Keep the signing identity
and identifier stable across updates. This does not guarantee that macOS's
session-scoped permissions stop prompting.

The hardened-runtime entitlement
`com.apple.security.cs.allow-dyld-environment-variables` preserves `DYLD_*` for
terminal programs. It does not disable library validation for core itself, nor
override restrictions in Apple-protected child programs. Core needs no JIT,
debugging, or unsigned-memory exceptions. Camera, audio-input, and Apple Events
entitlements permit user-approved terminal workloads; they do not grant access
without consent. There is no App Sandbox.

`scripts/mac-bundle` assembles **Torcho Core.app** with the same Info.plist as
its executable. `scripts/mac-sign` signs the executables and then the bundle.
`scripts/mac-notarize` submits the bundle zip, waits for acceptance, and staples
and validates its ticket when Apple notary credentials are provided.

The installer stages and verifies the complete bundle, checks that it runs, then
atomically exchanges it with the installed bundle. It does not re-sign, strip,
or add quarantine. Entry points in `HC_INSTALL_DIR` (default `~/.local/bin`)
resolve to the newest bundle at the fixed physical path
`~/.local/share/torcho-core/active/Torcho Core.app`, via the `current` symlink.
Previous bundles are kept aside while their cores or holders run; later installs
reclaim unused previous bundles.

After launchd detachment the core uses a SETEXEC responsibility disclaimer;
each holder does the same. Terminal programs never disclaim: the live holder
must remain their privacy subject across core restarts. Missing SPI falls back
to inherited responsibility with a diagnostic. Existing pre-upgrade holders
cannot be repaired by restarting the core: users must recreate those terminals
if privacy access is broken. Updates never kill them automatically.

## Verification and restoring notarization

The release workflow signs with `scripts/mac-sign` and skips
`scripts/mac-notarize` when `APPLE_API_KEY`, `APPLE_API_KEY_ID`, or
`APPLE_API_ISSUER` is unset, logging the skip. When Apple signing credentials
are absent, `scripts/mac-sign` logs the skip and produces ad-hoc signed
archives, and the tag build still publishes. The tag release no longer requires
Developer ID signing or notarization.

To restore Developer ID signing and notarization, provide these repository
secrets:

- `APPLE_CERTIFICATE_P12`: base64-encoded Developer ID Application certificate
  exported as a `.p12`, including its private key.
- `APPLE_CERTIFICATE_PASSWORD`: the password for that `.p12`.
- `APPLE_API_KEY`: App Store Connect API private key (the contents of the `.p8`).
- `APPLE_API_KEY_ID`: that API key's ID.
- `APPLE_API_ISSUER`: that API key's issuer ID.

The existing `scripts/mac-sign` and `scripts/mac-notarize` call sites in
`.github/workflows/release.yml` remain in place behind secret presence checks,
so supplying the secrets re-enables Developer ID signing and notarization
without workflow edits. A failed notarization then fails that step and blocks
publishing.

For native scratch checks, `tests/macos.rs` verifies launchd isolation and the
embedded identity. Compile `crates/herdr-core/tests/macos-dyld.c` with `cc`
for a non-Apple probe: with no arguments it checks that DYLD_LIBRARY_PATH equals
`/herdr-identity-test`; with core PID and caller PID arguments it checks their
coalitions differ. Start only an isolated core with scratch XDG paths and
HC_SESSION, set that DYLD value on startup, then run the probe using both
`hc exec` and `hc run`. Reject a smoke if its core.log contains
`launchd startup failed`, even if child commands succeed.

These checks do not attempt LAN access or trigger privacy prompts. A GUI Mac
still needs a separately approved Local Network test; CI success cannot prove
prompt wording, System Settings visibility, or user-grant persistence.
