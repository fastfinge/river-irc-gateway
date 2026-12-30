//! Wiring the pieces together and running the gateway.

use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use tokio::sync::{mpsc, watch};

use crate::auth::{secure_dir, TokenStore};
use crate::bridge::{spawn_refresh_loop, Bridge, Catalog};
use crate::config::Config;
use crate::irc::server::{Server, ServerHandle};

/// How many River→IRC updates may queue before the bridge starts dropping
/// them. Large enough that a burst of room events never loses one, small
/// enough that a stalled IRC side cannot grow without bound.
const IRC_COMMAND_QUEUE: usize = 4096;

pub async fn serve(cfg: Arc<Config>, allow_empty: bool) -> Result<()> {
    let tokens_path = cfg.token_store_path();
    secure_dir(&cfg.river.data_dir).with_context(|| {
        format!(
            "creating the data directory {} (it holds River signing keys, so it must be writable \
             only by this user)",
            cfg.river.data_dir.display()
        )
    })?;
    let tokens = Arc::new(RwLock::new(TokenStore::load(&tokens_path)?));

    // Sanity warnings that are not fatal but that an operator wants to know
    // about *before* clients start failing to authenticate.
    if cfg.server.require_auth {
        let store = tokens.read().unwrap_or_else(|e| e.into_inner());
        for persona in cfg.enabled_personas() {
            if store.for_persona(&persona.name).is_empty() {
                tracing::warn!(
                    "persona `{}` has no session token: mint one with \
                     `river-irc-gateway token add --persona {}`",
                    persona.name,
                    persona.name
                );
            }
        }
    }
    if cfg.enabled_personas().next().is_none() && !allow_empty {
        anyhow::bail!(
            "no personas are configured, so there is nothing to bridge.\n\
             Add one with `river-irc-gateway persona add --name <name> --nick <nick> \
             --room <room key>`, or pass --allow-empty to start anyway."
        );
    }

    // The shape canary, before any stream starts: does riverctl still print the
    // keys this gateway reads? The parsers are tolerant enough to read a
    // renamed field as `None`, which is how an upstream change turns into a
    // quiet channel instead of a loud log. Findings never stop the gateway —
    // it relays whatever still works — but they must be impossible to miss.
    if cfg.river.canary_on_startup {
        let canary = crate::river::canary::Canary::from_config(&cfg.river);
        for persona in cfg.enabled_personas() {
            let Some(room) = persona.rooms.first() else {
                continue;
            };
            let config_dir = cfg.persona_dir(&persona.name);
            for finding in canary
                .check_room(&persona.name, &config_dir, &room.room)
                .await
            {
                if finding.ok {
                    tracing::info!(
                        persona = %persona.name,
                        check = %finding.name,
                        "canary: {}",
                        finding.detail
                    );
                } else {
                    tracing::error!(
                        persona = %persona.name,
                        check = %finding.name,
                        "riverctl's output no longer matches what this gateway reads: {}. The \
                         gateway keeps running; upgrade riverctl (`cargo install riverctl`) and run \
                         `river-irc-gateway doctor`",
                        finding.detail
                    );
                }
            }
        }
    }

    let catalog = Arc::new(RwLock::new(Catalog::default()));
    // River -> IRC.
    let (command_tx, command_rx) = mpsc::channel(IRC_COMMAND_QUEUE);
    let handle = Arc::new(ServerHandle::new(command_tx.clone()));
    // IRC -> River.
    let (request_tx, request_rx) = mpsc::channel(64);

    let server = Arc::new(Server::new(
        cfg.clone(),
        catalog.clone(),
        request_tx,
        tokens,
        command_tx,
    ));

    let parts = Bridge::build(cfg.clone(), catalog.clone(), handle.clone());
    let bridge = parts.bridge.clone();
    // `initialise` takes the Arc by value (it is an `Arc<Self>` method), so
    // hand it a clone and keep ours.
    bridge.clone().initialise().await?;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Supervise every room stream. These keep running whether or not anyone is
    // connected over IRC, so a client that joins later sees a live room.
    bridge.clone().start_streams().await;
    tokio::spawn(bridge.clone().run_requests(request_rx));
    {
        // Tripwire: nothing else polls this JoinHandle, and a panic in a
        // detached tokio task is swallowed. If the stream pipeline ever ends,
        // say so loudly instead of relaying nothing in silence.
        let run_streams = tokio::spawn(bridge.clone().run_streams(parts.streams));
        let tripwire_shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            let outcome = run_streams.await;
            // A normal shutdown also ends the pipeline; that is expected.
            if *tripwire_shutdown.borrow() {
                return;
            }
            match outcome {
                Err(panic) => {
                    tracing::error!("the River event pipeline ended unexpectedly: {panic}")
                }
                Ok(()) => {
                    tracing::error!("the River event pipeline ended; rooms are no longer relayed")
                }
            }
        });
    }
    spawn_refresh_loop(bridge.clone(), shutdown_rx.clone());
    // The node watchdog: a restarted Freenet node orphans every stream without
    // the stream processes noticing, so this is what brings relaying back.
    tokio::spawn(bridge.clone().run_node_watchdog(shutdown_rx.clone()));

    // Catch SIGINT/SIGTERM so systemd's stop and a Ctrl-C both shut down
    // cleanly: clients get a QUIT rather than a dropped socket.
    {
        let shutdown_tx = shutdown_tx.clone();
        tokio::spawn(async move {
            let mut sigterm =
                match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                    Ok(s) => s,
                    Err(e) => {
                        tracing::warn!("cannot listen for SIGTERM: {e}");
                        return;
                    }
                };
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = sigterm.recv() => {}
            }
            tracing::info!("a shutdown signal arrived; stopping");
            let _ = shutdown_tx.send(true);
        });
    }

    let server_task = tokio::spawn(server.clone().run(command_rx, shutdown_rx.clone()));
    let result = server_task.await;
    let _ = shutdown_tx.send(true);
    bridge.stop_streams().await;
    result.context("the server task panicked")?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Config, PersonaConfig, PersonaMode, RoomConfig};

    fn config_for_tests(bind: &str) -> Config {
        let mut cfg = Config::default();
        cfg.server.bind = bind.to_string();
        cfg.server.require_auth = false;
        cfg.personas.push(PersonaConfig {
            name: "sam".into(),
            nick: "sam".into(),
            mode: PersonaMode::Puppet,
            rooms: vec![RoomConfig {
                room: "ROOM".into(),
                channel: Some("#river-test-0001".into()),
                send: true,
            }],
            auto_join: true,
            single_session: false,
            enabled: true,
        });
        cfg
    }

    /// The task handle of a gateway started by `start_test_gateway`.
    type TestRun = tokio::task::JoinHandle<Result<()>>;

    /// Start the whole wiring (minus River) on a free port and return the
    /// address plus the pieces needed to stop it again. The bridge finds no
    /// riverctl identity, so it reports warnings and serves an empty catalog;
    /// what this harness proves is that the tasks are wired the way `serve`
    /// wires them and that a client can register and be placed in the control
    /// channel.
    async fn start_test_gateway_once(
    ) -> Option<(std::net::SocketAddr, watch::Sender<bool>, TestRun)> {
        // Reserve a free port, then let the server bind it itself.
        let probe = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);

        let mut cfg = config_for_tests(&addr.to_string());
        // A name unique to this port, so the readiness probe below can tell
        // OUR gateway from another test's that raced us onto the same port:
        // probe, drop, bind is a classic lost race between two tests.
        cfg.server.name = format!("rirc-test-{}", addr.port());
        cfg.river.data_dir = std::env::temp_dir().join(format!("rirc-test-{}", addr.port()));
        let cfg = Arc::new(cfg);

        let catalog = Arc::new(RwLock::new(Catalog::default()));
        let (command_tx, command_rx) = mpsc::channel(64);
        let handle = Arc::new(ServerHandle::new(command_tx.clone()));
        let (request_tx, request_rx) = mpsc::channel(8);
        let tokens = Arc::new(RwLock::new(
            TokenStore::load(&cfg.token_store_path()).unwrap(),
        ));
        let server = Arc::new(Server::new(
            cfg.clone(),
            catalog.clone(),
            request_tx,
            tokens,
            command_tx,
        ));

        let parts = Bridge::build(cfg.clone(), catalog.clone(), handle);
        let bridge = parts.bridge.clone();
        tokio::spawn(bridge.clone().run_requests(request_rx));
        tokio::spawn(bridge.clone().run_streams(parts.streams));

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let run = tokio::spawn(server.clone().run(command_rx, shutdown_rx.clone()));

        // Reserving the port and dropping it has a race: the kernel can hand
        // it to an outgoing connection before the server binds it, the bind
        // fails, and no client can ever connect. So confirm the listener is
        // really up; if it is not, throw this attempt away and take a new
        // port instead of failing the test on a lost race.
        let mut ready = false;
        // Generous: on a loaded machine (a CI runner or a busy server) a
        // test's thread can be starved for seconds at a time.
        //
        // Connecting is not enough: if another test's gateway raced us onto
        // this port, the connect succeeds against the WRONG server and every
        // later assertion talks to a gateway that is about to stop. So the
        // probe PINGs and demands a PONG naming this attempt's unique
        // server name.
        for _ in 0..400 {
            if run.is_finished() {
                break;
            }
            if probe_owns(addr, &cfg.server.name).await {
                ready = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        if ready {
            Some((addr, shutdown_tx, run))
        } else {
            let _ = shutdown_tx.send(true);
            None
        }
    }

    async fn start_test_gateway() -> (std::net::SocketAddr, watch::Sender<bool>, TestRun) {
        for _ in 0..5 {
            if let Some(started) = start_test_gateway_once().await {
                return started;
            }
        }
        panic!("could not start the test gateway on any free port");
    }

    /// Is the gateway on `addr` really OURS? Connect, PING, and require a PONG
    /// naming `server_name` — the name is unique to this attempt, so another
    /// test's gateway that won the port race answers with its own name and
    /// fails the check. PING is answered before registration, so no handshake
    /// is needed.
    async fn probe_owns(addr: std::net::SocketAddr, server_name: &str) -> bool {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let Ok(stream) = tokio::net::TcpStream::connect(addr).await else {
            return false;
        };
        let (read, mut write) = stream.into_split();
        if write.write_all(b"PING probe\r\n").await.is_err() {
            return false;
        }
        let mut lines = BufReader::new(read).lines();
        // The PONG is the first line; a couple of reads covers a server that
        // greets before answering.
        for _ in 0..4 {
            match tokio::time::timeout(std::time::Duration::from_secs(2), lines.next_line()).await {
                Ok(Ok(Some(line))) if line.contains(server_name) => return true,
                Ok(Ok(Some(_))) => continue,
                _ => return false,
            }
        }
        false
    }

    async fn stop_test_gateway(shutdown_tx: watch::Sender<bool>, run: TestRun) {
        let _ = shutdown_tx.send(true);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), run).await;
    }

    /// Connect to the test gateway, retrying: even a confirmed listener can
    /// refuse a connection for a moment under load. The budget is generous
    /// because a loaded machine can starve a test thread for seconds.
    ///
    /// Takes the server task so a failure can say whether the server died
    /// (and with what) or is alive and just not accepting.
    async fn connect_to(addr: std::net::SocketAddr, run: &TestRun) -> tokio::net::TcpStream {
        let mut last_err = None;
        match tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                match tokio::net::TcpStream::connect(addr).await {
                    Ok(s) => return Some(s),
                    Err(e) => {
                        last_err = Some(e);
                        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                    }
                }
            }
        })
        .await
        {
            Ok(Some(s)) => s,
            _ => panic!(
                "the gateway never accepted a connection: server_task_finished={} last_error={:?}",
                run.is_finished(),
                last_err
            ),
        }
    }

    #[tokio::test]
    async fn binds_and_registers_a_client_without_river() {
        let (addr, shutdown_tx, run) = start_test_gateway().await;

        let client = async {
            use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
            let stream = connect_to(addr, &run).await;
            let (read, mut write) = stream.into_split();
            let mut lines = BufReader::new(read).lines();
            write.write_all(b"CAP LS 302\r\n").await.unwrap();
            write.write_all(b"NICK tester\r\n").await.unwrap();
            write
                .write_all(b"USER tester 0 * :Tester\r\n")
                .await
                .unwrap();
            write.write_all(b"CAP END\r\n").await.unwrap();
            let mut saw_welcome = false;
            let mut saw_control_join = false;
            for _ in 0..40 {
                let line = match tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    lines.next_line(),
                )
                .await
                {
                    Ok(Ok(Some(line))) => line,
                    _ => break,
                };
                if line.contains(" 001 tester ") {
                    saw_welcome = true;
                }
                if line.contains("JOIN #river") {
                    saw_control_join = true;
                }
                if saw_welcome && saw_control_join {
                    break;
                }
            }
            (saw_welcome, saw_control_join)
        };
        let (saw_welcome, saw_control_join) = client.await;
        stop_test_gateway(shutdown_tx, run).await;

        assert!(saw_welcome, "the client should have registered");
        assert!(
            saw_control_join,
            "the client should have been put in the control channel"
        );
    }

    /// Regression: `NICK` for a nickname another connection holds used to
    /// await `persona_of` while holding the registry lock — the same mutex —
    /// a self-deadlock. Every later connection then hung before its first
    /// reply, including shutdown. Asking for a taken nick must be answered,
    /// and the gateway must keep serving afterwards.
    #[tokio::test]
    async fn asking_for_a_taken_nick_does_not_deadlock_the_gateway() {
        let (addr, shutdown_tx, run) = start_test_gateway().await;
        let client = async {
            use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
            let a = connect_to(addr, &run).await;
            let (ra, mut wa) = a.into_split();
            let mut la = BufReader::new(ra).lines();
            wa.write_all(b"NICK holder\r\nUSER holder 0 * :h\r\n")
                .await
                .unwrap();
            let mut registered = false;
            for _ in 0..40 {
                match tokio::time::timeout(std::time::Duration::from_secs(5), la.next_line()).await
                {
                    Ok(Ok(Some(line))) if line.contains(" 001 ") => {
                        registered = true;
                        break;
                    }
                    Ok(Ok(Some(_))) => continue,
                    _ => break,
                }
            }
            assert!(registered, "the first client should register");

            let b = connect_to(addr, &run).await;
            let (rb, mut wb) = b.into_split();
            let mut lb = BufReader::new(rb).lines();
            wb.write_all(b"NICK holder\r\nUSER holder2 0 * :h\r\n")
                .await
                .unwrap();
            let mut refused = false;
            for _ in 0..40 {
                match tokio::time::timeout(std::time::Duration::from_secs(5), lb.next_line()).await
                {
                    Ok(Ok(Some(line))) if line.contains(" 433 ") => {
                        refused = true;
                        break;
                    }
                    Ok(Ok(Some(_))) => continue,
                    _ => break,
                }
            }
            assert!(refused, "the taken nick should be refused with 433");

            // The deadlock, when it existed, was silent: this third client
            // hung before its welcome. It must still be served.
            let c = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                let c = connect_to(addr, &run).await;
                let (rc, mut wc) = c.into_split();
                wc.write_all(b"PING after\r\n").await.unwrap();
                let mut lc = BufReader::new(rc).lines();
                matches!(
                    lc.next_line().await,
                    Ok(Some(line)) if line.contains("PONG")
                )
            })
            .await
            .unwrap_or(false);
            assert!(c, "the gateway must answer a new client after the refusal");
        };
        client.await;
        stop_test_gateway(shutdown_tx, run).await;
    }

    /// Regression: text typed in the control channel is a command for the
    /// `river` bot. It used to fall through to the channel send path and be
    /// answered "No such channel" — in a channel the client was joined to.
    #[tokio::test]
    async fn control_channel_text_is_a_bot_command() {
        let (addr, shutdown_tx, run) = start_test_gateway().await;

        let client = async {
            use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
            let stream = connect_to(addr, &run).await;
            let (read, mut write) = stream.into_split();
            let mut lines = BufReader::new(read).lines();
            write.write_all(b"NICK tester\r\n").await.unwrap();
            write
                .write_all(b"USER tester 0 * :Tester\r\n")
                .await
                .unwrap();
            let mut registered = false;
            let mut help_seen = false;
            let mut nosuch_seen = false;
            for _ in 0..80 {
                let line = match tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    lines.next_line(),
                )
                .await
                {
                    Ok(Ok(Some(line))) => line,
                    _ => break,
                };
                if line.contains(" 001 tester ") {
                    registered = true;
                    // Once registered (and so joined to #river), ask for help
                    // *in the channel*, the way a user naturally would.
                    write.write_all(b"PRIVMSG #river :help\r\n").await.unwrap();
                }
                if line.contains("river-irc-gateway: River rooms are IRC channels here") {
                    help_seen = true;
                }
                if line.contains("No such channel") {
                    nosuch_seen = true;
                }
                if help_seen {
                    break;
                }
            }
            (registered, help_seen, nosuch_seen)
        };
        let (registered, help_seen, nosuch_seen) = client.await;
        stop_test_gateway(shutdown_tx, run).await;

        assert!(registered, "the client should have registered");
        assert!(
            help_seen,
            "HELP typed in the control channel should get the help text"
        );
        assert!(
            !nosuch_seen,
            "the control channel must not be answered with \"No such channel\""
        );
    }
}
