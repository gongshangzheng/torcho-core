# Security and trust

Core runs commands with your account's access. It is not a sandbox or a permission broker for agents.
Anyone who can connect to its API can run commands, read and change files, and control its terminals with that access.

[Back to the README](../README.md) · [API](../schema/README.md) · [Report a vulnerability](../SECURITY.md)

## What runs

The CLI starts a background core when it needs one.
Holder processes own the terminals so a core restart or update can leave programs running.
Programs run as the account that runs core, with its filesystem and network access.
Templates are shell commands and opening instructions, not isolation rules.

Do not run core as root or as an administrator unless you intend to give its clients that access.
A status of blocked can prevent a normal send, but it is not an access boundary against another client.

## Who can connect

On Unix, core listens on a local Unix socket, not a public TCP port.
It creates its state and socket directories with mode 0700.
It does not repair permissions on directories that already exist.
Keep custom socket paths in directories only your account can enter.
There is no separate API password or per-client permission check.
Other programs running as your account are part of the trust boundary.

On Windows, core uses named pipes. Their access rules allow the current account and SYSTEM.
The integrity label prevents a lower-integrity process from controlling an elevated core.
State files use the filesystem's directory permissions; core does not install a separate Windows state-directory ACL.

Do not expose the socket or forward the raw API to people you would not trust with a shell on that machine.

## Sessions

The default session is named default.
Setting `HC_SESSION` selects a separate core, terminals, and state directory:

```sh
HC_SESSION=scratch hc ls
```

Sessions are useful for tests and separate sets of work.
They are not security boundaries: another process under the same account can select the same session.
Config and templates are shared across sessions in the same config home.
Tests should also use scratch XDG directories so they do not touch your real state or config.

## Remote trust

SSH handles login, host keys, and encryption. Core carries its protocol through that connection.
A custom connection command must provide its own trust and transport guarantees.
Core does not add another encryption layer or authenticate a remote user itself.

Adding a machine gives local clients access to its hc account's commands, files, and terminals.
Trust the destination, the SSH target, and any custom connection command.
Machine installation or update copies executable code there, including `torcho` when the payload carries it, and restarts that session's core.
Remote installation skips the global skill refresh on that machine and reports the delivered file set.
Forgetting a machine removes the connection here, not its remote programs or state.
See [machines](machines.md).

## State and endpoints

| Item | Default |
| --- | --- |
| Unix state | `~/.local/state/herdr-core/<session>/` |
| Unix config | `~/.config/herdr-core/config.toml` |
| Windows state | `%LOCALAPPDATA%\herdr-core\<session>\` |
| Windows config | `%APPDATA%\herdr-core\config.toml` |
| Templates | A templates directory beside the config file |

`XDG_STATE_HOME` and `XDG_CONFIG_HOME` override the state and config homes on both platforms.
On Unix, sockets live under `$XDG_RUNTIME_DIR/herdr-core/` when set.
Otherwise core uses `/run/user/<uid>/herdr-core/` if that runtime directory exists, then falls back to the session's state directory.
The client socket is named `<session>.sock`; holder sockets sit beside it.
On Windows, pipe names include the account name and session.

`HC_SOCKET` overrides the client endpoint. Otherwise the socket setting in config can override it.
A custom endpoint does not move the state directory.
Keep Unix socket paths short; the OS limits their length.

State includes terminal records, saved screens and history, machine connections, peer records, and API documents.
Core and holder logs also live there. Treat the whole directory as private: terminal output and saved screens may contain secrets.
State is not encrypted by core. Removing state is destructive, not a way to stop running programs safely.

## Updates and signing

Network update is disabled. `hc update` without arguments and
`hc update --version` return an unavailable error and download nothing. Upgrade
by running the release install script again or by rebuilding from source with
`scripts/install-local.sh`. Both routes install `herdr-core`, `hc`, and `torcho`
together and refresh the global skill unless the skip conditions apply.
Local swaps restart the core while holders keep the terminals running.

The local form installs a local build or bundle:

```sh
hc update --from /path/to/herdr-core
```

Only use a build you trust. The updater's compatibility checks cover protocol
compatibility only, so review the local build before installing it.

Release installers download a manifest and archive from the
`gongshangzheng/torcho-core` GitHub Releases. Every archive carries both
`herdr-core` and `torcho`, and the installer verifies the archive's SHA-256
against the manifest before unpacking it. The manifest has no separate signing
key. The trust boundary is GitHub repository permissions, HTTPS, and the
manifest SHA-256. Anyone who controls the repository or its Release can replace
the archive and the manifest together. Users who need a path independent of
those controls should build from source.

Windows release archives are unsigned. The release workflow has no paid signing
step, and Windows may warn or block the downloaded installer or executables. Do
not assume a downloaded Windows build carries a signature.

macOS prebuilt archives are ad-hoc signed with identifier `dev.herdr.core` and
are not notarized. The installer verifies the bundle seal and that identifier
with the system `codesign` before installing `Herdr Core.app`. A browser
download carries the quarantine attribute; remove it before launching:

```sh
xattr -dr com.apple.quarantine "/path/to/Herdr Core.app"
```

To keep a stable privacy identity, use the source build route with
`scripts/setup-codesign-cert.sh` and `scripts/install-local.sh`, or extract the
archive and re-sign the bundle and executables locally with `scripts/mac-sign`.
Ad-hoc signatures change with each release, so macOS may ask for privacy access
again after an upgrade. Review or reset grants under System Settings, Privacy &
Security. [macOS signing](../distribution/macos-signing.md) gives the complete
steps.

On macOS, a release that ships `Herdr Core.app` installs as that bundle when hc
is installed under your home folder and not as root. As root or outside your
home folder, the installer places the plain `herdr-core` and `torcho`
executables, checked by SHA-256 and the bundle check where applicable. Bundles
downloaded through a manifest verify under the strict signature policy; a
custom `TORCHO_RELEASES_URL` does not loosen that check. Once hc runs from the
bundle, a local update refuses to replace it with a bare executable.
