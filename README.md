# asterisk-controller

The program that runs next to Asterisk® on a
[Gabion](https://github.com/gabion-dev) telephony node and controls it on
behalf of a Gabion application. It is part of the Gabion framework and is
licensed with it.

## What it is

A telephony node is Asterisk and this controller on one machine. The
controller writes Asterisk's whole configuration, connects to Asterisk's
control interface, and for every call opens a connection to the application.
It translates between Asterisk and the Gabion node protocol, which is
described in `protocol/`. When the application cannot be reached, the
controller carries out what the application's settings say for that case
(see [What happens to calls](#what-happens-to-calls)).

## What the node accepts and where it connects

From the network a node accepts only what Asterisk accepts:

- SIP from the telephone operators named in the node's settings, at the
  address `--sip` gives, over UDP or TCP as each operator's transport says —
  or over TLS at the address `--sip-tls` gives;
  Asterisk recognises an operator only by the address its calls come from; a
  call from any other address is refused. Without operators in the settings
  the controller configures no SIP transport;
- RTP call audio, on the UDP ports `--audio-ports` gives.

Nothing on the node accepts commands from the network:

- the controller listens only on the loopback address (`--listen`), for
  Asterisk's audio connections;
- Asterisk's HTTP server, which carries its control interface, listens only
  on the loopback address (`--asterisk-http`);
- Asterisk's management interface (AMI) is turned off.

The node opens its outside connections itself:

- the controller connects to the application at the address `--application`
  gives: one WebSocket connection for each conversation
  (`<address>/conversation`) and one standing service connection
  (`<address>/service`). For each prompt it needs it also makes a one-off
  `GET <address>/prompts/<identifier>`, and for each recording it has
  written a `PUT <address>/recordings/<identifier>` with the file — over
  HTTPS when the address is `wss://`, over plain HTTP when it is `ws://`;
- Asterisk connects to the operators, for outbound calls and transfers.

The application needs no open port towards the node. Every connection to it
carries the node's name and secret as HTTP Basic authentication. On every
WebSocket connection each side sends a ping at least every 10 seconds, and
30 seconds with nothing from the other side counts as a lost connection;
opening a connection is held to the same 30 seconds. A lost service
connection is opened again a second later.

## Running a node

You need:

- the controller binary — from a release of this repository (pre-releases so
  far), or built from source
  ([below](#building-and-checking-from-source));
- the Asterisk 22.11.0 tree the controller is checked against. The controller
  drives only that build: it reads the version and the list of modules from
  `<tree>/BUILD-INFO.txt` and does not start with another version, with
  other modules than that build's, or without that file.
  The controller puts that tree in place itself:

  ```sh
  asterisk-controller tree <directory>
  ```

  downloads release `22.11.0-r4` of
  [gabion-dev/asterisk-server](https://github.com/gabion-dev/asterisk-server)
  for this platform — Linux (x86_64, aarch64) or macOS (arm64, x86_64) —
  refuses it unless its SHA-256 is the one pinned in the controller, and
  unpacks it into `<directory>`, stamped with the release in
  `<directory>/.release`; a directory already stamped with it is kept as it
  is. Before anything is downloaded the machine is judged: on Linux every
  glibc library the tree needs must define the symbol version the tree asks
  for (the RHEL 9 family's and Amazon Linux 2023's glibc 2.34 do, a stock
  2.34 does not), on macOS Darwin 22 (macOS 13) or later is needed; a
  machine that falls short is told what it lacks. `scripts/fetch-asterisk.sh`
  runs it for `target/asterisk-server`. The tree is only read.

  ```sh
  asterisk-controller asterisk-release
  ```

  prints that pin as JSON — the release and, for each of the four archives,
  its name, its address, its SHA-256 and the glibc symbol version its tree
  needs of each glibc library (none on macOS) — for whoever has to know what
  a node of this controller runs without running one;
- a state directory for the node, with the node's secret in it
  ([below](#the-state-directory)).

### Starting

Start the controller first:

```sh
asterisk-controller --node <name> --listen 127.0.0.1:<port> \
    --application <wss://host[:port][/path]> \
    --asterisk-tree <directory> --state <directory> --run <directory> \
    --asterisk-http 127.0.0.1:<port> --audio-ports <first>-<last> \
    [--sip <address:port>] [--sip-public <address>] \
    [--sip-tls <address:port> --sip-tls-certificate <file> --sip-tls-key <file>]
```

- `--node` — the node's name, as the application knows it: 1 to 128
  characters, each an ASCII letter, a digit, `.`, `_` or `-`.
- `--listen` — where the controller accepts Asterisk's audio connections.
  A loopback address only.
- `--application` — the address of the application: `wss://host[:port][/path]`,
  without `?` or `#`. `ws://` is accepted only for a loopback address or
  `localhost`.
- `--asterisk-tree` — the Asterisk tree.
- `--state` — the node's state directory, an absolute path. It may not hold
  control characters or any of `, & ; $ ( ) [ ] { } \ " ' |`.
- `--run` — Asterisk's run directory, an absolute path: its console socket,
  `<run>/asterisk.ctl`, and its pid file. Apart from the state directory
  because a Unix socket path is short — at most 107 bytes on Linux, 103 on
  macOS. Asterisk would cut a longer one and make its socket elsewhere, so
  the controller does not start with such a path; the state directory may
  then lie as deep as it likes. The controller makes the directory, readable
  by its owner only. It never empties it: it may be started next to a
  running Asterisk, whose socket that is. Removing what a stopped Asterisk
  left behind is for whoever launches the node.
- `--asterisk-http` — where Asterisk's HTTP server and control interface
  listen; the controller writes it into Asterisk's configuration and
  connects there. A loopback address only.
- `--audio-ports` — the UDP ports Asterisk may use for call audio, first and
  last. The first must be even and not 0, the last odd.
- `--sip` — where Asterisk listens for operators' SIP. Needed only when the
  settings name an operator: with such settings stored and no `--sip`, the
  controller does not start. A new `--sip` takes effect only when Asterisk
  is started again — a running Asterisk kept listening on the old port when
  its configuration was reloaded (seen in a test on one machine with
  Asterisk 22.11.0).
- `--sip-public` — the IP address operators reach the node at, when it
  differs from the one in `--sip` (a machine behind address translation).
  It is written into Asterisk's SIP transports as their external signalling
  and media address.
- `--sip-tls`, `--sip-tls-certificate`, `--sip-tls-key` — where Asterisk
  listens for operators over TLS, and the node's certificate and private key
  (PEM files, absolute paths): all three or none. Needed when the settings
  name an operator whose transport is `tls`; with such settings stored and
  no `--sip-tls`, the controller does not start. Calls with such an operator
  have their audio encrypted too (SRTP), or there is no call. The
  operator's certificate is checked against the root certificates the
  machine trusts (`SSL_CERT_FILE` points at others); TLS 1.2 is used.

An unknown or missing argument, or one without a value, stops the controller
with the usage text.

Before it says it is ready, the controller checks the Asterisk version, reads
the stored settings, makes or reads the control secret, rewrites
`<state>/etc` whole, reads the node's secret and — for a `wss://` address,
or with `--sip-tls` — the machine's trusted root certificates (and with
`--sip-tls` the node's certificate and key), and starts listening on
`--listen`.
If any step fails it says why on standard error and exits with status 1.
When it is ready it prints one line on standard output:

```
asterisk-controller ready on <the --listen address>
```

Then start Asterisk on the configuration the controller wrote, and on nothing
else. The checks start it this way, on Linux with `LD_LIBRARY_PATH` set:

```sh
LD_LIBRARY_PATH=<tree>/lib <tree>/sbin/asterisk -C <state>/etc/asterisk.conf -f -n
```

`-f` keeps Asterisk in the foreground and `-n` turns off console colours;
Asterisk prints `Asterisk Ready.` when it has started. The controller finds
Asterisk by itself, trying every 250 milliseconds, and finds it again whenever
the connection is lost.

`<state>/etc` is rewritten whole on every start of the controller: do not
edit it.

When you renew the node's certificate in place — same file names — send the
controller SIGHUP (with certbot, from a `--deploy-hook`). Asterisk takes the
new certificate in without dropping a call; connections already open keep
the old one until they close.

### Starting with the launcher

The same binary starts the whole node — Asterisk together with the
controller — and keeps it running:

```sh
asterisk-controller launch --restarts <n> --stable-after <milliseconds> \
    --restart-delay <milliseconds> <the controller's arguments>
```

The launcher reads the controller's arguments the way the controller does and
starts nothing on arguments the controller would refuse (status 1). Then:

- it starts the controller, and Asterisk on the controller's ready line, as
  above;
- Asterisk is ready when it has printed `Asterisk Ready.` and its HTTP port
  answers as Asterisk; an Asterisk whose port another program holds is
  stopped;
- each of the two is started again after `--restart-delay` when it exits, at
  most `--restarts` times in a row; one that ran for `--stable-after` starts
  its count over. While one restarts, the other keeps running;
- when either has used up its restarts, the other is stopped too, and the
  launcher exits with status 2;
- on SIGTERM or SIGINT it stops Asterisk first and the controller after
  Asterisk has exited, and exits with status 0;
- SIGHUP is passed on to the controller.

It tells what happens on standard output, one JSON object per line, with the
field `event` first: `controller-ready`, `asterisk-ready`,
`asterisk-unusable`, `exited`, `given-up`, `stopped`. The output of the
controller goes to standard error as it is, Asterisk's after `asterisk: `.

### Installing on a Linux server

On a Linux server with systemd, the controller installs the node itself, as
root, from the binary of the release to install:

```sh
sudo ./asterisk-controller install \
    --node <name> --application wss://<host>/api/telephony/node \
    --public <the server's public address> --secret-from-stdin
```

It asks for the node's secret and does not show what is typed, so the secret
is in no command line and in no shell history.

It puts in place, each in a directory of its own version, this binary
(`/opt/gabion-telephony/controller/<version>/`) and the Asterisk tree it pins
(`/opt/gabion-telephony/asterisk-server/<release>/`, as `tree` does, the
machine judged first); a system user `gabion-telephony`; the state directory
`/var/lib/gabion-telephony`, readable by that user alone, with the node's
secret — read from stdin, never from the command line, which every user of the
machine sees — and a self-signed certificate for SIP over TLS (Amazon Chime
SDK Voice Connector does not check the node's certificate), made once and
kept; and the service `gabion-telephony`, which runs the launcher with SIP
over TLS on port 5061 (`--sip-tls-port` for another) and audio on UDP
10000–10999 (`--audio-ports` for others). Run again from another release, it
is the update: the new version is put beside the old one, the service is
pointed at it, and the running node is let empty first — it takes no new call
and the calls in progress end as they would — then it is restarted. Ctrl+C
while it empties restarts it at once, ending those calls. Run again without
`--secret-from-stdin`, it keeps the secret it has.

The service follows the launcher's rule: systemd starts the launcher again
when it dies, not when it gives the node up (status 2) or refuses its
arguments (status 1) — the reason is in `journalctl -u gabion-telephony`; a
stop signals the launcher alone, which stops Asterisk first; `systemctl
reload gabion-telephony` is SIGHUP for a renewed certificate.

SIGUSR1 to the launcher (`systemctl kill --kill-whom=main --signal=SIGUSR1
gabion-telephony`) is what the update sends: the node empties. A call that
arrives is turned away as congestion — the operator hears 503 and may take it
to another of its routes — and the application's request to start a
conversation is refused as `node_not_ready`; conversations going on are
carried to their end. `<run>/draining` says how many are left, down to 0.
Nothing turns it back: an emptied node is replaced.

### Settings

What the node does with calls — its operators, outbound lines, entries
(dialled numbers) with their fallbacks, and prompts — is its settings: the
`Settings` of `protocol/node-protocol.schema.json`. The application gives
them on the service connection. The node applies them while it runs — it
rewrites the dialplan and the operators' file and has Asterisk reload those
two — and keeps the last settings it applied in `<state>/settings.json`, on
which it starts next time. Settings it cannot take it refuses with the
reason, and keeps the ones it had — settings the protocol description does
not allow included: they are refused the same way, with the fingerprint of
what was sent, and the connection goes on.

Without `settings.json` the node has no settings, and no call enters or
leaves it. You may put a `settings.json` there yourself: the controller
starts on any file that passes the protocol description and the node's own
checks and that only its owner may read (it carries the operators'
passwords), and does not start with one that fails them.

### The state directory

You put there:

- `node-secret` — the node's secret, readable by its owner alone; give the
  application the same secret for the node's name. Leading and trailing
  white space is ignored. Without the file, with an empty one, or with one
  that others may read, the controller does not start;
- optionally `settings.json` (above).

The controller writes:

- `control-secret` — the password of the user `gabion-controller` of
  Asterisk's control interface, made once for the state directory and kept,
  mode 0600. A controller started next to a running Asterisk must present
  the password that Asterisk read when it started: keep this file while
  Asterisk runs. The controller does not start with an empty one or one that
  others may read — it never writes it so;
- `etc/` — every configuration file of Asterisk, mode 0700, rewritten on
  every start;
- `settings.json` — the settings last applied;
- `reports.jsonl` — reports of what the node did on its own that the
  application has not yet confirmed;
- `prompts/<sha256>.sln16` — the audio of prompts, fetched from the
  application and checked against their SHA-256; a prompt the settings no
  longer name is removed;
- `recordings/<identifier>` — the list of recordings the application does
  not have yet (see [Recordings](#recordings)).

It also creates `db/`, `keys/keys/`, `spool/recording/`, `run/`,
`log/cdr-csv/` and `cache/` for Asterisk, and names them in
`etc/asterisk.conf`; Asterisk writes recordings into `spool/recording/`.
Every file the controller writes is readable by its owner alone (mode 0600).

The state directory holds secrets: the control password in `control-secret`
and `etc/ari.conf`, the operators' passwords in `etc/pjsip.conf` and
`settings.json`. Keep the state directory accessible to the node's user only
(for example, `chmod 700`).

Every file is written under a temporary name, flushed to the disk and
renamed, and the rename is flushed too, so a file is never found half
written and survives a power loss once written; `reports.jsonl` is appended
to and flushed line by line.

### Output

Neither the controller nor Asterisk writes a log file: whoever starts them
keeps their output. The controller writes its ready line to standard output
and everything else to standard error, each line beginning with
`asterisk-controller:` or `conversation <id>:`. Asterisk writes to its
console only, at the levels notice, warning and error.

Lines that say the node is working:

- `asterisk-controller: settings <fingerprint> are applied: <n> operators, <n> lines, <n> entries`,
  or `asterisk-controller: the node has no settings yet: no call enters or leaves it`;
- `asterisk-controller: Asterisk 22.11.0 is to be started with <state>/etc/asterisk.conf`;
- `asterisk-controller ready on <address>`;
- `asterisk-controller: Asterisk is not there yet — <reason>` — until
  Asterisk is started;
- `asterisk-controller: connected to Asterisk`;
- `asterisk-controller: the application welcomed this node`;
- `asterisk-controller: SIGHUP — Asterisk's configuration follows the files it is made from`.

Lines that say something is wrong:

- `asterisk-controller: the connection to Asterisk is LOST` — Asterisk
  stopped, or the connection to it broke;
- `asterisk-controller: a REPORT IS LOST — <reason>` — a report could not be
  written, and the application will not learn what the node did;
- `asterisk-controller: no service connection — <reason>` — the application
  cannot be reached, or it refused the node;
- `asterisk-controller: settings <fingerprint> are refused — <reason>`;
- `asterisk-controller: prompt "<identifier>" is not here; …` — until it is
  fetched, a message fallback with it does not answer the caller and turns
  them away as a temporary failure (cause 41);
- `conversation <id>: FAILED — <reason>` — a conversation could not go on;
- `conversation <id>: recording <id> FAILED — <reason>` — a recording could
  not be made, or made no further; the application is told;
- `asterisk-controller: recording <id> is not with the application yet — <reason>`
  — the file stays on the node and is sent again; then
  `asterisk-controller: recording <id> is with the application`;
- `asterisk-controller: RECORDING <id> IS LOST — …` — the file of a
  recording is not on the node when it is to be sent; the application is
  told by a report (`recording_lost`).

While the controller keeps trying to reach Asterisk, the application or an
instance for a conversation, it says the reason once, and again only when the
reason changes.

## What happens to calls

### When the application cannot be reached

This is when no instance of the application takes a new conversation — none
can be reached, the one reached declines, or it says nothing for 30 seconds —
or when the instance that had a conversation is lost. Then:

- people connected to each other stay connected. The controller looks for an
  instance every second, and the instance that takes the conversation gets
  it as it is now — who is in it, in what state, who is connected to whom —
  and nothing of what the lost instance had asked for;
- a caller who was alone with the application is given the fallback of their
  entry from the settings. A transfer: the controller calls the fallback's
  number on the fallback's line, showing the line's number, and connects the
  caller to whoever answers; if the number cannot be dialled, or nobody
  answers, the caller is hung up. A message: the prompt is played to the
  caller, and the call ends;
- anyone else left with nobody to talk to is hung up.

The node reports each of these to the application on the service connection.
A report is kept in `reports.jsonl` until the application confirms it, and is
sent again, under the same identifier, after a lost connection or a restart
of the controller.

### When the controller is away

When the controller is not running, or not connected to Asterisk, Asterisk
acts alone on what the controller wrote:

- a new call tries to enter five times, a second apart — about four seconds.
  A controller that is back by then serves it. Otherwise Asterisk carries out
  the entry's fallback itself: a transfer on the line's operator, showing the
  line's number, or the prompt and the end of the call;
- calls already in progress stay in Asterisk, and people connected to each
  other go on talking. Audio between the application and participants stops
  until the controller is back.

Restarting the controller is up to whoever runs the node — the launcher
does it ([above](#starting-with-the-launcher)).

### When the controller is started again

A controller started next to a running Asterisk finds the calls left in it and
offers each conversation to the application as it is now, its recordings in
progress included. What the controller before it had built for audio is
removed and built anew when the application asks; reports it left
unconfirmed, and recordings it left unsent, are sent again.

### When Asterisk stops

When the connection to Asterisk is lost, the controller says `LOST` and looks
for Asterisk again every 250 milliseconds. It cannot tell at once whether
Asterisk stopped (on SIGTERM or SIGINT it hangs up every call before it exits)
or only the connection broke, so conversations wait: each owner is told the
telephony server is lost, audio paths end, and commands are refused until
it is back. When Asterisk is found again, a participant whose call ended
meanwhile leaves with the departure `lost`, the owner is told the server is
back, and a conversation with nobody left ends.

### Recordings

The application can record a conversation. The node records every voice in
it once — the participants' and the application's own, whoever is connected
to whom — into one file in the protocol's audio format, raw 16-bit linear
PCM at 16 kHz. A recording lasts until the application stops it or the last
participant is gone; a conversation does not end while it is being written.
When it is written, the node sends the file to the application,
`PUT <address>/recordings/<identifier>`, with its length, the node's
credentials and the conversation it is of in the `X-Gabion-Conversation`
header (so that an application which never saw the recording begin can
still keep the file), and deletes its copy only once the application has
answered 2xx: a file the application refuses or cannot be given stays on the node and
is sent again — when the application next welcomes the node, and every 10
seconds. A controller started again carries on the recordings in progress
and sends the ones left unsent. A file that is not on the node when it is to
be sent is lost, and the node reports the loss to the application
(`recording_lost`) the way it reports what it did on its own: the report is
kept until the application confirms it. How long a recording is kept is the
application's business, once it has the file.

### Calls the application places

The application can ask the node to call a number on one of the node's
lines. Such a call is judged and limited like any other outbound call of
that line — the countries it allows, its limit of simultaneous calls — and
shows the line's number.

### When a participant's audio stops arriving

Audio keeps arriving while a call lasts, in quiet moments too. When a
participant who reaches the node over SIP sends no audio for five seconds,
the controller tells the application, and hangs the call up unless the
application has asked to keep that participant longer. While the far end has
the call on hold, this is not judged. Asterisk's own RTP timeout is not set:
the controller alone decides. A call for which Asterisk keeps no audio count
is not watched, and the controller says so once on standard error.

### Other cases

- The controller warns of a missing prompt when it starts, and fetches it
  when the application welcomes the node; the dialplan is rewritten then, so
  the message is played from that moment.
- When the application breaks the protocol, the conversation ends.

## Stopping

On SIGTERM or SIGINT the controller exits with status 0. Run one controller
for one Asterisk: when another connection takes the node's application in
Asterisk — a second controller started next to it — the controller says its
application was `TAKEN` and exits with status 1. Nothing is cleaned
up — calls stay in Asterisk, people connected to each other go on talking,
and the next controller carries the calls on; reports not yet confirmed stay
in `reports.jsonl`.

The controller never starts or stops Asterisk. Stopping Asterisk ends every
call of the node.

## Building and checking from source

The machine needs:

- Rust as pinned in `rust-toolchain.toml` (1.99.0, with clippy and rustfmt);
  rustup installs it on first use;
- a C compiler: `ring`, the cryptography library of the controller's TLS,
  compiles C code;
- for `scripts/fetch-asterisk.sh`: bash and access to github.com — the
  controller downloads and unpacks the tree itself;
- for the tests: the Asterisk tree (from the script, or `ASTERISK_TREE`
  pointing at one), `127.0.0.2` and `127.0.0.3` as addresses of the machine,
  and the `kill` command; the path of
  the system's temporary directory may not hold the characters `--state`
  refuses, because the tests keep a node's state directory there;
- for the Java side: a JDK 25, and `cargo` on the `PATH` — the Java message
  types are generated by `cargo run -p protocol-java`. The Gradle wrapper
  downloads Gradle 9.8.1 and the libraries, which are checked against pinned
  checksums.

```sh
cargo build --locked -p asterisk-controller   # target/debug/asterisk-controller
cargo fmt --all --check
cargo clippy --all-targets --locked
scripts/fetch-asterisk.sh
cargo test --locked
(cd java && ./gradlew check)
```

The controller is checked against a real Asterisk — the tree the script
fetches — on one machine. The test starts the controller, then Asterisk on
the configuration the controller wrote, which Asterisk must load without a
single warning or error. A second Asterisk plays the telephone network: the
operator at `127.0.0.1` and a stranger at `127.0.0.2`. The test itself plays
the application, over `ws://` on the loopback address. Without an Asterisk
tree the test fails and says how to get one. A separate test, without Asterisk,
has the controller reach an application over TLS with a certificate made for
the test. The Java side is compiled with Error Prone and NullAway, every
warning an error; its check runs the library through the shared vectors,
plays the application on the service connection of the controller built
from this repository, without Asterisk, holds the hand-written part to full
documentation.

`.github/workflows/checks.yml` runs the same checks on every push and pull
request — once more inside Amazon Linux 2023 — and installs the node on fresh
Linux machines (x64 and ARM64) as root, judging the service
(`scripts/check-install.sh`). `.github/workflows/release.yml` builds a release for Linux (x64 and
ARM64, glibc 2.34 or newer) and macOS 13 or newer (Apple Silicon and Intel),
each on a machine of its own platform after every check passed there, starts
each binary on clean hosts, and publishes the release only when all did and
the dependency audit of the repository passed (`.github/workflows/audit.yml`,
also run by hand from the Actions tab: every release the repository pins is
its newest one, or a lag declared in `gabion-audit.json` with its reason). It
publishes no library.

The Java library goes to the repository of `dev.gabion` libraries,
https://maven.gabion.dev/, as `dev.gabion:node-protocol:<version>` with a
version of its own (`java/build.gradle.kts`), by
`.github/workflows/library.yml` run by hand from `main`, and only when the
library changed — its protocol description, the generator of its types or its
hand-written part. A published file is never replaced there: that workflow
refuses a version the repository has with other sources, and its jars are
built byte for byte the same from the same sources, so a run that stopped
half-way is run again. It signs in to AWS with GitHub's OIDC token as this
repository's publishing role; no key is stored. The versions up to
`0.1.0-dev.8` were published to Maven Central first; the workflow copies such a
version from Central unchanged. A controller release goes out only while the
library's sources are exactly those published under its version
(`scripts/library-is-published.sh` compares the sources jar built here with
the one in the repository), and its notes name that library.
`(cd java && ./gradlew publishLibraryPublicationToLayoutRepository)` lays the
library out in `java/build/layout`.

## Status

Early development; pre-releases only. Not built yet: the application's
requests for browser call legs and device facts; calls from user endpoints
and web passes; operators that require registration.

## License

[Business Source License 1.1](LICENSE) — the license of the Gabion framework,
the same file. The Licensed Work it names, Gabion Framework, includes this
controller.

The Asterisk name and logos are trademarks owned by Sangoma US Inc. This
project is not affiliated with, endorsed by, or sponsored by Sangoma or the
Asterisk project.
