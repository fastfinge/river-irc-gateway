# Installing river-irc-gateway

This walks through a working deployment: a Freenet node, `riverctl`, the gateway,
an identity, an IRC token, and a service that keeps it running. Every command is
one line and none of them need a browser except where noted.

## 1. Check the pieces you need

You need a Freenet node that is up and answering, and `riverctl` on `PATH`.

```text
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:7509/   # 200 means the node is up
riverctl --version                                                # 0.2.38 or newer
```

If `riverctl` is missing:

```text
cargo install riverctl
```

If you are building the gateway from source you also need Rust 1.82+:

```text
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
```

## 2. Install the gateway

From a checkout:

```text
cargo install --path .
```

or straight from git:

```text
cargo install --git https://github.com/fastfinge/river-irc-gateway
```

That puts `river-irc-gateway` in `~/.cargo/bin`. Both the binary and `riverctl`
must be on the `PATH` of whatever user runs the service.

## 3. Write a configuration file

```text
river-irc-gateway init
```

The file is `~/.config/river-irc-gateway/config.toml` (or `$XDG_CONFIG_HOME`,
or whatever `--config`/`RIVER_IRC_CONFIG` points at). Open it and check:

* `server.bind` — `127.0.0.1:6667` by default. Keep loopback and reach it over an
  SSH tunnel (section 7), or bind a private interface if the machine is on a
  private network. Do not bind `0.0.0.0` on a host with a public address unless
  you mean it: anyone who can reach the port and has a token can read and write
  as your River identity.
* `river.riverctl` — leave as `riverctl` if it is on `PATH`, otherwise an
  absolute path.
* `river.node_url` — leave commented out for a node on the same machine; set it
  for a node elsewhere, e.g. `ws://10.0.0.5:7509/v1/contract/command?encodingProtocol=native`.
* `river.data_dir` — where River keys and IRC tokens live. Defaults to
  `~/.local/share/river-irc-gateway`; it is created mode 0700.

The config file itself contains no secrets, so it is fine to keep it in git.

## 4. Add a persona

A persona is one River identity the gateway speaks as. For yourself, one is
enough.

```text
river-irc-gateway persona add --name me --nick me
```

`--name` is the internal name the CLI uses; `--nick` is the IRC nickname the
gateway appears with in channels (and, in `relay` mode, the name it signs with).

## 5. Give the persona a River identity

You have three options; you can mix them, and each room can come from a different
one.

### a. Create a new room (the gateway owns it)

```text
river-irc-gateway room create --persona me --name "My room" --nickname me
```

This creates the room, stores the new identity in the persona's directory, adds
the room to the config, and prints the room key and the share link to send to
other people. The room is invitation-only, which is River's default; add
`--private` for an end-to-end encrypted room.

Other people join by redeeming an invitation. As the owner, make one:

```text
riverctl invite create '<room owner key>'
```

and send the resulting code, or the share link, to the person joining.

### b. Join an existing room

Paste whichever of these you were given — an invitation code, a share link, a
short handle, or the bare room key:

```text
river-irc-gateway room join --persona me --room '<invitation code or link>'
```

If the room is invitation-only, `room admission` will say so:

```text
riverctl room admission '<room key>'
```

Rooms that admit members by proof of work rather than by invitation cannot be
bridged — see the troubleshooting entry on open public rooms.

### c. Move your identity from River into IRC

This is the option to use if you want IRC to be *you* rather than a new member:
same display name, same avatar, same access, and messages signed by your own key.

1. In River, open the room, choose **Back up identity**, and copy the whole
   block, header and footer included.
2. Put it in a file only you can read:

   ```text
   chmod 600 /tmp/river-identity.txt
   ```

3. Import it into the persona:

   ```text
   river-irc-gateway identity import --persona me --room '<room key>' --file /tmp/river-identity.txt
   river-irc-gateway identity whoami --persona me
   ```

   The second command prints the member id and nickname the persona now signs
   as; check that it matches what River shows for you. Then delete the file:
   that token *is* the key.

The reverse works too, for moving an identity the gateway created into River's
UI:

```text
river-irc-gateway identity export --persona me --room '<room key>' > /tmp/identity.txt
```

then paste the file's contents into River's "Restore identity" flow. Treat the
output like a password: it is one.

Check your work at any point:

```text
river-irc-gateway room list --persona me     # what riverctl holds, and what the config lists
```

## 6. Mint an IRC token

```text
river-irc-gateway token add --persona me --label laptop
```

The token is printed once, as `rirc_` plus 64 hex characters. Only its digest is
stored. Use it in your IRC client as the server password:

```text
/server 127.0.0.1 6667 <token>
```

or with SASL PLAIN (any username, token as the password). One token per device;
list and revoke them with:

```text
river-irc-gateway token list
river-irc-gateway token revoke <id>
```

Minting or revoking takes effect on the running gateway immediately — no restart
needed.

## 7. Reach it from another machine

If the gateway listens on loopback and your IRC client is elsewhere, tunnel it:

```text
ssh -N -L 6667:127.0.0.1:6667 user@gateway-host
```

then point the client at `127.0.0.1:6667`. To make that persistent on Windows,
the same approach as any other SSH tunnel works: a scheduled task running
`ssh -N -L ...` at login.

If the client and the gateway are both on a private network (WireGuard, Nebula,
a home LAN), binding the gateway straight to that interface is simpler:

```toml
[server]
bind = "192.168.1.3:6667"
```

## 8. Run it as a service

Create `~/.config/systemd/user/river-irc-gateway.service`:

```ini
[Unit]
Description=IRC gateway for River (Freenet)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=%h/.cargo/bin/river-irc-gateway serve
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
```

A copy is in [contrib/river-irc-gateway.service](contrib/river-irc-gateway.service).
Then:

```text
systemctl --user daemon-reload
systemctl --user enable --now river-irc-gateway
systemctl --user status river-irc-gateway
journalctl --user -u river-irc-gateway -f
```

To keep it running after you log out, allow user services to linger:

```text
loginctl enable-linger "$USER"
```

Useful environment variables for the service:

* `RIVER_IRC_CONFIG` — the config path, if it is not the default.
* `RIVER_IRC_LOG` — a tracing filter, e.g. `RIVER_IRC_LOG=debug` for per-event
  detail or `RIVER_IRC_LOG=warn` to quiet it down.

## 9. Check the deployment

```text
river-irc-gateway doctor
```

It checks, one line each: the config, how many personas are enabled, the mode of
the data directory, whether each persona has a token, `riverctl` and its version,
the Freenet node, whether each persona has an identity in each of its rooms, and
whether the listen address is free. It exits non-zero if anything failed, which
makes it usable from a monitoring script.

## Troubleshooting

**`464 :Password incorrect (unknown or revoked token)`**
The token is wrong, revoked, or belongs to a different persona's store. Check
`token list`, and check that `river.riverctl`/`river.data_dir` point where you
think: every instance of the gateway uses the config you gave it, not a global
one.

**`464 :This gateway requires authentication`**
`server.require_auth` is on and the client sent no `PASS`. Configure the client's
server password or SASL PLAIN.

**The channel list is empty**
No persona has a room, or the persona's `riverctl` store does not have the room
yet. `river-irc-gateway room list --persona <name>` shows both sides; `room join`
adds rooms. Then wait for the roster refresh (`river.roster_refresh_secs`) or
restart the gateway.

**`persona `me` has no River identity for room ...`**
`riverctl identity whoami` finds no key for that room in that persona's
directory: import an identity, or join the room as this persona.

**`room join` says the room needs an invitation, or the room is an open public one**
The gateway needs a room membership that `riverctl` stores in its local room
data, which means an invitation. A room with open (proof-of-work) admission is
deliberately not stored: `riverctl` will join it, but afterwards cannot stream or
read it back, so there is nothing to bridge. Ask a member of that room for an
invitation (`riverctl invite create '<room owner key>'`), or have the owner close
open admission (`riverctl room config '<room key>' --public-admission false`) and
invite you.

**`error: unexpected argument '--private'` (or similar from riverctl)**
Your `riverctl` is older than the gateway expects. `cargo install riverctl` to
update it.

**Someone's name shows as `user-<hash>`**
Their River nickname has no characters IRC can carry (emoji-only, for example),
so the gateway hashed it. Set an explicit `channel` per room or ask them to add
ASCII to their River nickname. IRC nicknames are case-insensitive, so two River
members differing only by case will look the same; the member id in `WHOIS`
tells them apart.

**Messages show twice in one client**
Check that you are not logged in twice with two different tokens for the same
persona in the same channel: that is you seeing your own second session.
Otherwise, please file a bug with the `msgid` from the two copies.

**Stream keeps restarting, or `STATUS` in `#river` reports failures**
`riverctl` exits 75 when River re-keys a room, which is normal and the gateway
retries. A storm of failures usually means the Freenet node is unreachable; check
`curl http://127.0.0.1:7509/`. If `river.subscribe = true` is set, try leaving it
off: polling keeps working when a room re-keys and a subscription does not.

**Nothing happens after `serve --allow-empty`**
That flag starts the gateway with no personas, on purpose. Add a persona.

## Upgrading

```text
cargo install --path . --force      # or: cargo install --git ... --force
systemctl --user restart river-irc-gateway
```

The config file and the data directory are forward-compatible; new options get
defaults. Removing a persona (`persona remove`) leaves its identity directory on
disk, so re-adding it finds its keys again. To destroy an identity, delete
`<data_dir>/personas/<name>/` yourself.

## Uninstalling

```text
systemctl --user disable --now river-irc-gateway
rm ~/.config/systemd/user/river-irc-gateway.service
rm -rf ~/.config/river-irc-gateway ~/.local/share/river-irc-gateway
cargo uninstall river-irc-gateway
```

The second-to-last line deletes your River identities for these personas. Export
them first (`identity export`) if you want them back, and note that an identity
exported from River and imported here was never stored anywhere else — losing it
loses the ability to write as that member, though you can always ask a room owner
to invite you again.
