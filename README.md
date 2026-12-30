# river-irc-gateway

An IRC gateway for [River](https://github.com/freenet/river), the group chat that
runs on [Freenet](https://freenet.org). It presents each River room as an IRC
channel and each River member as an IRC nickname, so you can take part in River
rooms from any IRC client — Irssi, WeeChat, HexChat, a phone client, an
accessibility-focused client, whatever you already have configured.

River has no IRC bridge of its own; this is one. It talks to River through the
official `riverctl` command line, one supervised `riverctl` process per
(persona, room), so it does not need to link against River's internals and keeps
working as `riverctl` grows.

Tested against `riverctl` 0.2.38 and a Freenet v1.0.0 node.

## How River maps onto IRC

* A River **room** is a channel. The name is derived from the room's display
  name and its key, e.g. `#river-lounge-9f3c`, or set explicitly with
  `channel = "#lounge"` in the config.
* A River **member** is a nickname. River nicknames that are not valid IRC
  nicknames are sanitized (emoji-only names become `user-<hash>`), and each
  member also shows its River member id, so two people with similar names stay
  distinguishable.
* A persona's IRC connection may claim the nickname of its **own** River
  identity (the one it signs messages with). While the connection is up, it
  fronts that identity: NAMES lists the connection instead of the River
  presence, and WHOIS finds the connection first. When it disconnects, the
  River presence simply returns. A nickname used by *someone else's* River
  identity stays blocked, so one human can never appear as another.
* A River **message** is a `PRIVMSG`, with IRCv3 `time` and `msgid` tags, split
  into `[1/2]`-style chunks if it is longer than an IRC line.
* A River **reply** is a `PRIVMSG` carrying the `+draft/reply` its message was
  written against, under both names that tag has had: `+draft/reply` (what the
  clients in the wild implement) and `+reply` (the ratified one). Clients ignore
  a tag they do not know, so both go out.
* A River **edit** is a `PRIVMSG` carrying `+draft/edit=<msgid>`, the body being
  the replacement text.
* A River **delete** is `REDACT <channel> <msgid> <reason>`, which is what the
  `draft/message-redaction` capability is for.
* A River **reaction** is a `TAGMSG` carrying `+draft/react` (or
  `+draft/unreact`) and the `+draft/reply` naming the message it acts on.
* River's own "joined the room" announcement is dropped: the join is already
  there as the `JOIN` the gateway synthesises from the room's membership. Only
  that exact text is dropped — a member who types it is a member who typed it.
* **Bans, nickname changes and room changes** are notices in the channel, from
  the member who did it.
* The gateway itself lives in a control channel (`#river` by default) as a
  `river` bot: `HELP`, `ROOMS`, `WHOAMI`, `STATUS`, `LIST`, and `JOIN` / `PART`
  to add and remove rooms (see [Rooms from IRC](#rooms-from-irc)).

Each of the IRCv3 forms is only legal for a client that negotiated the
capability, and is invisible to one that did not, so the readable notice still
goes out by default next to it — see [IRCv3](#ircv3) for what each client gets
and the setting that turns the duplicate off.

## IRCv3

The gateway speaks IRCv3, and every tag-based feature is opt-in per client, so a
client that negotiates nothing behaves exactly as it always has.

Advertised capabilities (`CAP LS 302`): `cap-notify`, `echo-message`,
`message-tags`, `server-time`, `batch`, `labeled-response`, `standard-replies`,
`draft/message-redaction`, `sasl=PLAIN`.

What the gateway does with them:

* `message-tags` — the `time`, `msgid`, `+draft/reply`, `+reply` and
  `+draft/edit` tags on the lines above. A client that did not negotiate it gets
  the same lines with no tags at all.
* `echo-message` — the sender gets its own `PRIVMSG` back, tagged with the River
  `msgid` that was assigned and with the reply tag it sent. Without it the client
  shows its own line locally, which is what a plain client expects.
* `draft/message-redaction` — `REDACT` for a deletion. The spec says a `REDACT`
  must not be forwarded to a client that did not ask for this capability, so
  those clients get the notice instead.
* `standard-replies` — a refused command is a `FAIL` (`FAIL EDIT
  INVALID_EDIT`, `FAIL DELETE INVALID_DELETE`). Without it the same thing
  arrives as a notice from the `river` bot.
* `server-time` — the `time` tag, in UTC.

Sending, from the client's side:

* A **reply** is `@+draft/reply=<msgid> PRIVMSG <channel> :text`, or the same
  with `+reply`. Either tag is read; a message with neither is a plain message.
* A **reaction** is `@+draft/react=👍;+draft/reply=<msgid> TAGMSG <channel>`, and
  removing one is the same with `+draft/unreact`. `+react` and `+unreact` are
  read as well, for clients written against the older proposal. A `TAGMSG`
  carrying both removes, since that cannot add something the user never sent.
* An **edit** is `@+draft/edit=<msgid> PRIVMSG <channel> :replacement`, and a
  **deletion** is `REDACT <channel> <msgid>` (a reason may follow; River has
  nowhere to keep one, so it is accepted and dropped).
* River decides whether a write is allowed: it only lets the author edit or
  delete a message, and only lets a member react once per emoji. `riverctl`
  reports success for a write the room contract may refuse, so the gateway can
  report its own refusals (bad input, a channel the client is not in, a bridge
  that is not running) but cannot promise the room agreed.

`ircv3_fallback_notices` (default `true`) also sends the readable notice to the
clients that did get the IRCv3 form. Turn it off for a pure IRCv3 line: clients
that render the tags then see an edit as an edit, a deletion as a deletion and a
reaction as a reaction, with no duplicate line — while clients that cannot render
the tags still get the notice, because it is the only form they understand.

## Requirements

* A reachable Freenet node with River support (the gateway defaults to
  `ws://127.0.0.1:7509`).
* [`riverctl`](https://github.com/freenet/river/tree/main/cli) 0.2.x or newer on
  `PATH`: `cargo install riverctl`.
* Rust 1.82 or newer to build the gateway: `cargo install --path .`.
* At least one River room, and an invitation to it if you are not the owner.

## Quick start

```text
river-irc-gateway init                     # writes ~/.config/river-irc-gateway/config.toml
river-irc-gateway persona add --name me --nick me
river-irc-gateway room join --persona me --room '<invite code or share link>'
river-irc-gateway token add --persona me   # prints the IRC password once
river-irc-gateway doctor                   # checks the node, riverctl, identities, port
river-irc-gateway serve
```

Then point an IRC client at `127.0.0.1:6667` with the token as the server
password, and the room appears as a channel. There is a longer walk-through,
including a systemd service, in [INSTALL.md](INSTALL.md).

## Identities and authentication

There are two separate layers, and it is worth keeping them apart.

### The IRC side: session tokens

An IRC client proves which River identity it may speak as with a session token,
minted by `river-irc-gateway token add --persona <name>`. A token looks like
`rirc_` followed by 64 hex characters, is shown exactly once, and is stored on
disk only as a SHA-256 digest in `<data_dir>/tokens.json` (mode 0600).

Clients present it either way an IRC client can:

* as a server password: `/server host 6667 <token>`, which sends `PASS`; or
* with SASL PLAIN, any username and the token as the password.

Tokens are per device: mint one per machine, label it (`--label phone`), and list
or revoke them with `token list` / `token revoke <id>`. A token that is minted or
revoked while the gateway is running takes effect immediately. A gateway with
`require_auth = false` accepts anyone who can reach the port — only sensible for
a read-only view of rooms that are already public within your network.

### The River side: personas

A **persona** is one River identity that the gateway speaks as. Each persona gets
its own `riverctl` config directory under `<data_dir>/personas/<name>/`, holding
its River signing keys (mode 0700), so two personas never share or clobber a key.

River identities are per room: being `sam` in room A and `sam` in room B are two
different member ids and two different keys. A persona therefore has one identity
per room it is in, and each of those can come from a different place:

* **Created by the gateway.** `river-irc-gateway room create --persona me --name
  "My room" --nickname me` makes a room and an identity for it. This is the
  gateway's own member: fine for a bridge or a bot.
* **Joined with an invitation.** `river-irc-gateway room join --persona me --room
  '<invitation code>'` (or a share link, or a bare room key, or a short handle —
  paste whichever you have) redeems an invitation and stores the new identity.
  Room members create invitations with `riverctl invite create <room key>` or
  from River's own UI. Invitations are the supported way in; see the note on open
  public rooms under known limitations.
* **Imported from River**, so IRC *is* you. River's "Back up identity" button
  produces an identity token; `river-irc-gateway identity import --persona me
  --room <room key>` takes it, and from then on messages sent over IRC are signed
  by your own key and appear in River as you, and River clients see your display
  name and avatar. `identity export --persona me --room <room key>` goes the other
  way, so you can move an identity the gateway created into River's UI.

To check what a persona actually signs as, `river-irc-gateway identity whoami
--persona me` prints the member id, nickname and key per room, offline.

### Several clients at once

* **One persona, several clients.** Any number of connections can use the same
  token: your laptop and your phone are both "you", which is how a bouncer-like
  setup is supposed to feel. Each connection picks its own IRC nickname, and a
  second connection that asks for a nickname already in use gets a `_` suffix
  rather than a collision. Set `single_session = true` on the persona if you
  would rather a new login kicks the old one off.
* **Several personas in one room.** Configure two personas with the same room and
  both appear as members of the channel. Each has its own River identity, so
  River sees two members; the gateway de-duplicates messages that arrive on both
  personas' streams, so nothing is printed twice. This is the way to have one IRC
  connection per person, each with their own River account.
* **One identity, many IRC nicks.** A persona in `relay` mode uses one River
  identity for the whole gateway and prefixes each message with the IRC nickname
  that sent it (`<nick> text`). Useful when you want a single shared River member
  for a group of IRC users; the trade-off is that River cannot tell them apart.
* **Yourself twice.** If you send a message from IRC, the sender's own client
  does not get an echo of it (IRC clients print what you type), and neither do
  your other connections on the same persona; everyone else, on IRC or in River,
  sees it normally.

## Rooms from IRC

A room can be added to, or taken away from, the persona a connection speaks as
without touching the server: the config file and the running gateway are both
updated, so the change survives a restart.

```text
JOIN <invitation code, share link, handle or room key> [nickname] [#channel]
PART <#channel, room key, handle or room name>
```

`JOIN` in the control channel is the same thing as `river-irc-gateway room join`
on the host: it redeems the invitation (or joins the key directly), learns the
persona's identity in the room, starts relaying it, and writes it to the config.
The nickname is only used the first time — it is what accepting an invitation
records — and defaults to the persona's IRC nick. The connection is put into the
new channel as soon as the room is being relayed.

`PART` is the same as `river-irc-gateway room remove`: the persona leaves the
room on River, its stream stops, the channel goes away, and the config forgets
it. Naming anything else about the room works too — its handle, its key, or the
room's own name. If another persona is in the same room, only this persona
leaves, and the channel stays for the others.

Both are also spelled `ADD` and `LEAVE`/`REMOVE`. They need an authenticated
connection: an anonymous one is read-only and is told so. Anything that goes
wrong after the change took effect is reported rather than hidden — a config
file that could not be written, or a River leave the node did not confirm (the
membership then stays in `riverctl`'s store and can be retried by hand).

## Commands

```text
river-irc-gateway serve                        run the gateway
river-irc-gateway init                         write a starter config
river-irc-gateway doctor                       check a deployment, one line per check
river-irc-gateway persona add|remove|list      the River identities the gateway speaks as
river-irc-gateway room add|create|join|remove|list  the rooms a persona takes part in
river-irc-gateway identity import|export|whoami  move River identities in and out
river-irc-gateway token add|list|revoke        IRC session tokens
```

Every subcommand takes `--config <path>` (or `RIVER_IRC_CONFIG`) and reads the
same TOML file; `river-irc-gateway <command> --help` explains the flags.

## Configuration

`river-irc-gateway init` writes a commented starter file; the full set of options
is documented in [config.example.toml](config.example.toml). The config holds no
secrets — River keys and token digests live in `river.data_dir`, which is created
mode 0700 — so it is safe to commit, copy between hosts, or paste into an issue.

The settings most people change:

* `server.bind` — where to listen. The default is loopback; put an SSH tunnel in
  front of it, or bind to a private interface (WireGuard, Nebula, a LAN address)
  deliberately.
* `server.require_auth` — leave it on unless the rooms are already public to
  everyone who can reach the port.
* `river.riverctl` and `river.node_url` — where the binary and the Freenet node
  live, when they are not on `PATH` and on `127.0.0.1:7509`.
* `river.data_dir` — where the keys and tokens live.
* `server.ircv3_fallback_notices` and `river.suppress_join_messages` — the two
  toggles for what clients see rather than what River stores, described in
  [IRCv3](#ircv3) and [How River maps onto IRC](#how-river-maps-onto-irc). Both
  default to on.

Streams are kept alive by the gateway itself, because a Freenet node restart
does not kill them: the connection dies while the process keeps running and
printing nothing. See [Stream lifetime](#stream-lifetime-and-node-restarts) for
the three defences and the settings that tune them.

## Stream lifetime and node restarts

Restarting the Freenet node (an upgrade, a container restart) orphans every
running stream: `riverctl message stream` keeps running, but its connection to
the node is gone, so it delivers nothing and says nothing. An exit-based
supervisor cannot see that, and the failure looks exactly like a quiet room.

Three things cover it, innermost first:

1. **A connection check.** Every 15 seconds, a running stream's own file
   descriptors and the kernel's socket tables (`/proc`) are read; a stream with
   no established connection to the node for two checks in a row is killed, and
   the supervisor immediately starts a fresh one. This is what turns a node
   restart into about twenty seconds of silence. Linux only; elsewhere steps 2
   and 3 are the recovery.
2. **A hard age bound** (`stream_max_age_secs`, default 300). Every stream is
   recycled at that age, which recovers even a stream whose socket looks alive
   but is not, and bounds the damage from anything the connection check cannot
   see.
3. **A node probe** (`node_probe_interval_secs`, default 20), which asks the
   node for a websocket connection and, when the node was unreachable and is
   answering again, restarts every stream at once.

Because a recycle restarts the stream, `stream_initial_messages` (default 5)
replays the last few messages so the seconds in between are not a hole. The
gateway's de-duplication drops anything it has already shown, so a recycle
does not repeat messages the clients have seen.

## Noticing a riverctl that changed under us

This gateway reads `riverctl`'s JSON, and riverctl's JSON is not a versioned
contract. Upstream says so plainly: new fields are added to events regularly
(the message table has grown twice), a consumer should key off `type` and
tolerate unknown fields, and a program should never ask for `--events all`
because it gains every event kind a later release adds.

Tolerating additions is easy. The dangerous direction is the other one: a
*renamed* or dropped field parses perfectly well and simply reads as absent, so
the gateway goes quiet instead of loud. Both silent relaying failures this
project has had were that shape — the CLI said nothing anyone could act on.

So the gateway carries a **shape canary** (`src/river/canary.rs`). It runs at
startup (`canary_on_startup`, default true) and in `river-irc-gateway doctor`,
and it asks not "did it parse?" but **"are the keys the bridge reads still in
the payload?"**:

* `room list`, `identity whoami` and `member list` are checked for the keys the
  gateway reads, with the keys that *were* present quoted as evidence when one
  is missing.
* A real `riverctl message stream` is run with the flags the gateway really
  passes, for a few seconds (`canary_secs`, default 5; 0 disables the canary),
  and its event lines are parsed. That catches a flag that moved, an exit code
  that changed meaning, an event kind outside the list being asked for, and a
  line that stopped being JSON.

Findings are logged and never stop the gateway: it keeps relaying whatever
still works, and the operator decides whether the change needs an upgrade, a
workaround, or a port to the library API.

Deliberately **not** done: pinning a riverctl version. An out-of-date riverctl
is not protected by being pinned — it is left behind. River occasionally re-keys
a room's contract, which moves the room to a new address; a client too old to
move it stops carrying traffic until a current client does, and riverctl itself
nags on stderr to `cargo install riverctl`. A pin is a deadline, not a strategy:
the point of noticing a shape change is to make the upgrade small and
deliberate, not to avoid it.

## Security notes

* A session token is gateway access, not a River key: someone with the token can
  read every room the persona is in and write as that persona, but cannot export
  or reuse the River signing key.
* River signing keys sit in `<data_dir>/personas/<persona>/` (mode 0700). Backing
  that directory up is backing up the identities; `identity export` gives you a
  portable copy you can import into River instead.
* The gateway speaks for its personas whether or not anyone is connected over
  IRC: streams run continuously so a client that connects later sees a live room.
* `server.line_split_bytes` limits River-to-IRC message chunks; lower it if a
  client behind a strict proxy truncates long lines.

## Known limitations

* **Open public rooms are not bridged.** `riverctl` can join a room that admits
  members by proof of work (`room join --pow`), but it deliberately keeps no
  record of an open membership: the room never enters its local room storage, so
  it cannot be streamed or read back afterwards, and only one-shot sends work.
  Rooms must be joined by invitation for the gateway to bridge them. A room owner
  can close proof-of-work admission and invite people instead
  (`riverctl room config <room> --public-admission false`).
* Direct messages are not bridged; rooms only.
* No history on connect: a client that joins sees messages from the moment its
  stream started (plus the `stream_initial_messages` replayed when a stream is
  recycled), not the room's history. (River's own history is in River.)
* River's typing indicators and read receipts have no IRC equivalent and are
  dropped.
* The gateway can report its own refusals, not River's. `riverctl` prints success
  for a write the room contract may then refuse (an edit of a message that is not
  yours, a second reaction with the same emoji, an edit of a message id that no
  longer exists), so an IRC client sees no error while the room stays unchanged.
  Checking means looking at River, not at IRC.
* A reaction, edit or deletion names a `msgid` that dates from before this
  gateway relayed the message (history it never streamed) is still sent on: a
  client with no such message ignores the tag, which is the correct behaviour and
  looks like nothing happened.
* The gateway is one process per Freenet node, serving every persona from that
  node's client API. There is no federation between gateways.
* `riverctl` is a moving target. The gateway asks for the JSON output mode and
  tolerates prose where it must, but a `riverctl` that renames a subcommand will
  need a matching change here.

## Development

```text
cargo test          # unit tests, no network needed
cargo clippy --all-targets
cargo build --release
```

The code is laid out as: `config` (the TOML file and derived values), `auth`
(tokens and identity-token helpers), `irc` (wire protocol, server, client state
machine), `river` (running `riverctl`, its JSON, its event stream), `bridge`
(routing between the two worlds, de-duplication) and `provision` (the CLI
subcommands that set a deployment up).

## License

MIT. See [LICENSE](LICENSE).

## Hive mirror

This repository is also published on Hive, a git forge on Freenet: http://127.0.0.1:7509/v1/contract/web/AqiX61ZEVgTVWudkbTqDv8w57vsQ24ZhjytEGVwzas7A/#/h/FB5tNuSq23W7MxBPhnJkne8zCPVoXtL5AmHvyZ7is2sW/river-irc-gateway

Clone it from the Freenet network with:

    git clone hive://FB5tNuSq23W7MxBPhnJkne8zCPVoXtL5AmHvyZ7is2sW/river-irc-gateway