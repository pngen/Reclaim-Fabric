//! Behavior under faults: connections that misbehave, nodes that go away
//! during a reclaim, and coordinators that restart in the middle of one.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use reclaim_fabric::backends::{BackendRegistry, FileBackend, MemoryBackend};
use reclaim_fabric::coordinator::{Clock, Coordinator, CoordinatorConfig, FrozenClock};
use reclaim_fabric::errors::ReclaimError;
use reclaim_fabric::integrity::ContentHash;
use reclaim_fabric::lifecycle::LifecycleState;
use reclaim_fabric::node::{Node, NodeConfig};
use reclaim_fabric::object::{PhysicalKind, PhysicalLocation, ReclaimObject, Replica};
use reclaim_fabric::persistence::{
    Attempt, AttemptStatus, JournalEntry, JournalPhase, Reservation, Store,
};
use reclaim_fabric::pressure::PressureRegistry;
use reclaim_fabric::protocol::{CreateObjectRequest, ReclaimRequest};
use reclaim_fabric::recovery::{journal_payload, with_physical_deletions};
use reclaim_fabric::transport::{
    Client, Reply, Request, RequestHandler, Server, ServerConfig, WireMessage,
};
use uuid::Uuid;

const START_MS: i64 = 1_000_000;

// ----------------------------------------------------------------------
// Transport
// ----------------------------------------------------------------------

struct RunningServer {
    server: Arc<Server>,
    addr: String,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl RunningServer {
    fn start(handler: RequestHandler) -> RunningServer {
        let config = ServerConfig {
            bind_addr: "127.0.0.1:0".into(),
            shutdown_poll_ms: 5,
            ..Default::default()
        };
        let server = Arc::new(Server::new(config, handler).unwrap());
        let addr = server.local_addr().unwrap();
        let running = server.clone();
        let thread = std::thread::spawn(move || {
            let _ = running.serve();
        });
        RunningServer {
            server,
            addr,
            thread: Some(thread),
        }
    }

    fn echo() -> RunningServer {
        Self::start(Arc::new(|req: Request| {
            if req.method == "panic" {
                panic!("handler panic requested by the test");
            }
            Reply::ok(req.id, serde_json::json!({ "echo": req.method }))
        }))
    }
}

impl Drop for RunningServer {
    fn drop(&mut self) {
        self.server.request_shutdown();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[test]
fn server_waits_out_a_pause_inside_a_frame() {
    let server = RunningServer::echo();
    let request = serde_json::to_vec(&Request {
        id: 7,
        method: "slow".into(),
        payload: serde_json::json!({}),
    })
    .unwrap();
    let frame = WireMessage::request(request).encode();
    let mut raw = TcpStream::connect(&server.addr).unwrap();
    raw.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    raw.write_all(&frame[..frame.len() / 2]).unwrap();
    std::thread::sleep(Duration::from_millis(1_400));
    raw.write_all(&frame[frame.len() / 2..]).unwrap();
    let reply = WireMessage::decode(&mut raw).unwrap().unwrap();
    let reply: Reply = serde_json::from_slice(&reply.payload).unwrap();
    assert!(reply.ok, "{:?}", reply.error);
    assert_eq!(reply.id, 7);
}

#[test]
fn server_closes_a_connection_that_it_gives_up() {
    let server = RunningServer::echo();
    let mut raw = TcpStream::connect(&server.addr).unwrap();
    raw.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    raw.write_all(&[0u8; 16]).unwrap();
    let mut answer = Vec::new();
    // The error reply, and then the end of the stream. No other client
    // connects in the meantime.
    raw.read_to_end(&mut answer)
        .expect("the server must close a connection that it rejected");
    assert!(!answer.is_empty());
}

#[test]
fn server_outlives_a_handler_that_panics() {
    let server = RunningServer::echo();
    for round in 0..3 {
        let mut client = Client::connect(&server.addr, 3_000).unwrap();
        let started = Instant::now();
        assert!(client.call("panic", serde_json::json!({})).is_err());
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "round {round}: the client had to wait for its own timeout"
        );
        let mut next = Client::connect(&server.addr, 3_000).unwrap();
        assert!(next.call("ping", serde_json::json!({})).unwrap().ok);
    }
}

// ----------------------------------------------------------------------
// Coordinator
// ----------------------------------------------------------------------

struct Fixture {
    root: tempfile::TempDir,
    clock: Arc<FrozenClock>,
}

impl Fixture {
    fn new() -> Fixture {
        Fixture {
            root: tempfile::tempdir().unwrap(),
            clock: Arc::new(FrozenClock::new(START_MS)),
        }
    }

    fn store_path(&self) -> String {
        self.root
            .path()
            .join("store.db")
            .to_str()
            .unwrap()
            .to_string()
    }

    fn dir(&self, name: &str) -> std::path::PathBuf {
        self.root.path().join(name)
    }

    fn open_with(&self, archive: bool) -> Result<Coordinator, ReclaimError> {
        let backends = BackendRegistry::new();
        backends.register(Arc::new(MemoryBackend::new("memory")))?;
        for name in ["file:a", "file:b"] {
            let dir = self.dir(&name.replace(':', "-"));
            backends.register(Arc::new(FileBackend::new(name, dir)?))?;
        }
        let archives: Vec<Arc<dyn reclaim_fabric::archive::ArchiveBackend>> = if archive {
            vec![Arc::new(reclaim_fabric::archive::LocalFsArchive::new(
                "local-fs",
                self.dir("archive"),
            )?)]
        } else {
            Vec::new()
        };
        Coordinator::open(
            CoordinatorConfig {
                store_path: self.store_path(),
                process_id: "test-coordinator".into(),
                reservation_ttl_ms: 60_000,
                node_heartbeat_timeout_ms: 30_000,
                node_addr: None,
            },
            backends,
            PressureRegistry::new(),
            archives,
            self.clock.clone(),
        )
    }

    fn open(&self) -> Result<Coordinator, ReclaimError> {
        self.open_with(true)
    }

    fn node(&self, coordinator_addr: &str) -> Node {
        let backends = BackendRegistry::new();
        backends
            .register(Arc::new(
                FileBackend::new("disk", self.dir("node-disk")).unwrap(),
            ))
            .unwrap();
        Node::start(
            NodeConfig {
                name: "n1".into(),
                process_id: "p".into(),
                coordinator_addr: coordinator_addr.into(),
                bind_addr: "127.0.0.1:0".into(),
                heartbeat_interval_ms: 100,
            },
            backends,
        )
        .unwrap()
    }
}

fn serve(coordinator: &Arc<Coordinator>) -> RunningServer {
    RunningServer::start(reclaim_fabric::cli::build_handler(coordinator.clone()))
}

fn cheap_object() -> ReclaimObject {
    let mut o = ReclaimObject::new(Uuid::new_v4(), 0, "checkpoint", 1000, START_MS);
    o.reuse_probability = 0.01;
    o.recompute_cost = Some(1.0);
    o.memory_cost_per_byte_sec = 1.0;
    o
}

fn create(
    coordinator: &Coordinator,
    payload: &[u8],
    target: &str,
    replicate_to: &[&str],
) -> ReclaimObject {
    coordinator
        .create_object(&CreateObjectRequest {
            object: cheap_object(),
            payload_b64: Some(reclaim_fabric::base64_payload(payload)),
            target_backend: Some(target.into()),
            replicate_to: replicate_to.iter().map(|s| s.to_string()).collect(),
        })
        .unwrap()
}

fn reclaim(coordinator: &Coordinator, id: Uuid) -> Result<bool, ReclaimError> {
    coordinator
        .reclaim(&ReclaimRequest {
            object_id: id,
            actor: "tester".into(),
            force: true,
        })
        .map(|report| report.reclaimed)
}

fn state_of(coordinator: &Coordinator, id: Uuid) -> LifecycleState {
    coordinator
        .store()
        .unwrap()
        .require_object(&id)
        .unwrap()
        .lifecycle_state
}

fn wait_until(limit: Duration, mut done: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        if done() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    done()
}

fn files_in(dir: &Path) -> usize {
    std::fs::read_dir(dir).map(|d| d.count()).unwrap_or(0)
}

/// Write the records of a reclaim that stopped in its physical phase.
fn leave_reclaim_open(store: &Store, object: &ReclaimObject, now: i64) {
    let replicas = store.replicas_for(&object.id).unwrap();
    let mut pending = object.clone();
    pending.lifecycle_state = LifecycleState::ReclaimPending;
    store.update_object(&pending).unwrap();
    let attempt_id = Uuid::new_v4();
    let planned = journal_payload(object, &replicas, &[]).unwrap();
    store
        .create_reclaim_reservation(
            &JournalEntry {
                attempt_id,
                object_id: object.id,
                generation: object.generation,
                phase: JournalPhase::Reserved,
                created_at_ms: now,
                updated_at_ms: now,
                payload: planned.clone(),
            },
            &Reservation {
                reservation_id: Uuid::new_v4(),
                attempt_id,
                object_id: object.id,
                generation: object.generation,
                node: "coordinator".into(),
                created_at_ms: now,
                expires_at_ms: now + 60_000,
                status: "OPEN".into(),
            },
            &Attempt {
                attempt_id,
                object_id: object.id,
                generation: object.generation,
                node: "coordinator".into(),
                created_at_ms: now,
                updated_at_ms: now,
                status: AttemptStatus::Open,
            },
        )
        .unwrap();
    store
        .update_journal_phase(&attempt_id, JournalPhase::Validated, now)
        .unwrap();
    store
        .start_journal_physical(
            &attempt_id,
            &with_physical_deletions(&planned, &replicas).unwrap(),
            now,
        )
        .unwrap();
}

/// A crash between two planned deletions leaves one copy. The next start has
/// to finish the reclaim; the deleted copy cannot come back.
#[test]
fn restart_finishes_a_partly_deleted_object() {
    let f = Fixture::new();
    let id;
    {
        let c = f.open().unwrap();
        let o = create(&c, b"two copies", "file:a", &["file:b"]);
        id = o.id;
        let store = c.store().unwrap();
        leave_reclaim_open(&store, &o, f.clock.now_ms());
        let first = store
            .replicas_for(&id)
            .unwrap()
            .into_iter()
            .find(|r| r.location.backend == "file:a")
            .unwrap();
        c.backend("file:a")
            .unwrap()
            .delete(&first.location.key)
            .unwrap();
    }
    let c = f.open().expect("the coordinator must start again");
    assert_eq!(state_of(&c, id), LifecycleState::Reclaimed);
    assert_eq!(files_in(&f.dir("file-b")), 0, "the second copy is left");
    let store = c.store().unwrap();
    assert!(store.replicas_for(&id).unwrap().is_empty());
    assert!(store.list_open_journal().unwrap().is_empty());
    assert_eq!(store.dedup_count().unwrap(), 0);
}

/// Finishing a reclaim must not take the payload of an object that stored the
/// same content after the crash.
#[test]
fn restart_keeps_a_payload_that_another_object_uses_now() {
    let f = Fixture::new();
    let (id, other);
    {
        let c = f.open().unwrap();
        let o = create(&c, b"shared later", "file:a", &["file:b"]);
        id = o.id;
        let store = c.store().unwrap();
        leave_reclaim_open(&store, &o, f.clock.now_ms());
        let second = create(&c, b"shared later", "file:b", &[]);
        other = second.id;
        let gone = store
            .replicas_for(&id)
            .unwrap()
            .into_iter()
            .find(|r| r.location.backend == "file:a")
            .unwrap();
        c.backend("file:a")
            .unwrap()
            .delete(&gone.location.key)
            .unwrap();
    }
    let c = f.open().expect("the coordinator must start again");
    assert_eq!(state_of(&c, id), LifecycleState::Reclaimed);
    assert_eq!(state_of(&c, other), LifecycleState::Hot);
    let kept = c.store().unwrap().replicas_for(&other).unwrap().remove(0);
    assert_eq!(
        c.read_payload("file:b", &kept.location.key).unwrap(),
        b"shared later"
    );
}

fn stray_replica(object_id: Uuid, now: i64) -> Replica {
    Replica {
        replica_id: Uuid::new_v4(),
        object_id,
        generation: 0,
        location: PhysicalLocation {
            backend: "file:a".into(),
            key: "stray".into(),
            kind: PhysicalKind::Hot,
        },
        size: 5,
        content_hash: ContentHash::of(b"stray"),
        created_at_ms: now,
        verified_at_ms: Some(now),
        valid: true,
        owner_node: None,
    }
}

/// Creation writes the replica rows before the object row. A crash in between
/// must not keep the coordinator from starting.
#[test]
fn restart_drops_the_replicas_of_an_unfinished_creation() {
    let f = Fixture::new();
    {
        let c = f.open().unwrap();
        c.store()
            .unwrap()
            .add_replica(&stray_replica(Uuid::new_v4(), f.clock.now_ms()))
            .unwrap();
    }
    let c = f.open().expect("the coordinator must start again");
    assert!(c.store().unwrap().all_replicas().unwrap().is_empty());
}

/// The replicas of an object that did exist are evidence of a damaged store.
#[test]
fn restart_still_refuses_a_lost_object_row() {
    let f = Fixture::new();
    {
        let c = f.open().unwrap();
        create(&c, b"known object", "file:a", &[]);
    }
    {
        let raw = rusqlite::Connection::open(f.store_path()).unwrap();
        assert_eq!(raw.execute("DELETE FROM objects", []).unwrap(), 1);
    }
    let error = f.open().err().expect("a lost object row must be reported");
    assert!(error.to_string().contains("missing object"), "{error}");
}

/// A node that stops during a reclaim must not stop the coordinator. The
/// reclaim is settled when the node is back.
#[test]
fn coordinator_goes_on_when_a_node_stops_during_a_reclaim() {
    let f = Fixture::new();
    let c = Arc::new(f.open().unwrap());
    let server = serve(&c);
    let node = f.node(&server.addr);
    let o = create(&c, b"on the node", "n1/disk", &[]);
    drop(node);

    assert!(reclaim(&c, o.id).is_err());
    assert_eq!(state_of(&c, o.id), LifecycleState::ReclaimPending);
    let local = create(&c, b"still working", "file:a", &[]);
    assert!(reclaim(&c, local.id).unwrap());

    f.clock.advance(31_000);
    let _node = f.node(&server.addr);
    assert!(
        wait_until(Duration::from_secs(10), || {
            state_of(&c, o.id) != LifecycleState::ReclaimPending
        }),
        "the reclaim is still open although its node is back"
    );
    // Nothing had been deleted, so the object is usable again.
    assert_eq!(state_of(&c, o.id), LifecycleState::Hot);
    assert!(wait_until(Duration::from_secs(5), || {
        reclaim(&c, o.id).unwrap_or(false)
    }));
    assert_eq!(files_in(&f.dir("node-disk")), 0);
}

/// A node can only register with a running coordinator, so an open reclaim on
/// a node must not keep the coordinator from starting.
#[test]
fn coordinator_starts_before_the_node_of_an_open_reclaim() {
    let f = Fixture::new();
    let id;
    {
        let c = Arc::new(f.open().unwrap());
        let server = serve(&c);
        let node = f.node(&server.addr);
        let o = create(&c, b"node payload", "n1/disk", &[]);
        id = o.id;
        leave_reclaim_open(&c.store().unwrap(), &o, f.clock.now_ms());
        drop(node);
        std::fs::remove_dir_all(f.dir("node-disk")).unwrap();
        drop(server);
    }
    let c = Arc::new(f.open().expect("the coordinator must start again"));
    assert_eq!(state_of(&c, id), LifecycleState::ReclaimPending);
    assert!(reclaim(&c, id).is_err(), "the open reclaim owns the object");
    let server = serve(&c);
    let _node = f.node(&server.addr);
    assert!(
        wait_until(Duration::from_secs(10), || {
            state_of(&c, id) == LifecycleState::Reclaimed
        }),
        "the reclaim is still open although its node is back"
    );
    assert!(c.store().unwrap().list_open_journal().unwrap().is_empty());
}

/// Not being able to ask a node is no proof of damage.
#[test]
fn verify_keeps_the_replicas_of_an_unreachable_node() {
    let f = Fixture::new();
    let c = Arc::new(f.open().unwrap());
    let server = serve(&c);
    let node = f.node(&server.addr);
    let o = create(&c, b"valid copy", "n1/disk", &[]);
    drop(node);
    let result = c.verify(&o.id, "tester").unwrap();
    assert_eq!(result["results"][0]["ok"], false);
    let store = c.store().unwrap();
    assert!(store.replicas_for(&o.id).unwrap()[0].valid);
    assert!(store.list_failures(10).unwrap().is_empty());
}

/// Without its archive backend an archived object cannot be reclaimed. That
/// has to be known before the hot copy is deleted.
#[test]
fn reclaim_without_the_archive_backend_deletes_nothing() {
    let f = Fixture::new();
    let id;
    {
        let c = f.open().unwrap();
        let o = create(&c, b"archived object", "file:a", &[]);
        id = o.id;
        c.archive(&id, "tester").unwrap();
    }
    let c = f.open_with(false).unwrap();
    let error = reclaim(&c, id).unwrap_err();
    assert!(matches!(error, ReclaimError::ArchiveFailure(_)), "{error}");
    assert_eq!(files_in(&f.dir("file-a")), 1);
    assert_eq!(state_of(&c, id), LifecycleState::Archived);
    assert!(c.store().unwrap().list_open_journal().unwrap().is_empty());
}

/// Another connection sees every commit, just as a restart after a crash
/// does. None of them may show the object without a replica.
#[test]
fn compression_never_leaves_an_object_without_a_replica() {
    let f = Fixture::new();
    let c = f.open().unwrap();
    let objects: Vec<Uuid> = (0..12)
        .map(|i| create(&c, format!("{i}").repeat(4_000).as_bytes(), "file:a", &[]).id)
        .collect();
    let path = f.store_path();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let watching = stop.clone();
    let watcher = std::thread::spawn(move || {
        let raw = rusqlite::Connection::open(path).unwrap();
        let mut uncovered = raw
            .prepare(
                "SELECT COUNT(*) FROM objects
                 WHERE id NOT IN (SELECT object_id FROM replicas)",
            )
            .unwrap();
        ready_tx.send(()).unwrap();
        let mut worst = 0i64;
        while !watching.load(std::sync::atomic::Ordering::SeqCst) {
            let now: i64 = uncovered.query_row([], |r| r.get(0)).unwrap();
            worst = worst.max(now);
        }
        worst
    });
    ready_rx.recv().unwrap();
    for id in &objects {
        c.compress(id, "tester").unwrap();
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(watcher.join().unwrap(), 0);
    for id in &objects {
        assert_eq!(state_of(&c, *id), LifecycleState::Compressed);
    }
    assert_eq!(files_in(&f.dir("file-a")), objects.len());
}

/// A store that is locked for a while, for example by a backup, fails the
/// calls of that time only.
#[test]
fn coordinator_recovers_from_a_busy_store() {
    let f = Fixture::new();
    let c = f.open().unwrap();
    let o = create(&c, b"busy store", "file:a", &[]);
    {
        let raw = rusqlite::Connection::open(f.store_path()).unwrap();
        raw.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert!(c.touch(&o.id, "tester").is_err());
        raw.execute_batch("ROLLBACK").unwrap();
    }
    c.touch(&o.id, "tester")
        .expect("the coordinator still owns its store");
}

/// A coordinator whose store was taken over can only reject requests. Its
/// process has to end, so that whoever supervises it notices.
#[test]
fn coordinator_process_ends_when_another_one_took_over() {
    use std::io::BufRead;
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store.db");
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_reclaim-fabric"))
        .args(["coordinator", "start", "--bind", "127.0.0.1:0", "--store"])
        .arg(&store)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let mut line = String::new();
    std::io::BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert!(line.starts_with("READY "), "{line}");
    let raw = rusqlite::Connection::open(&store).unwrap();
    raw.busy_timeout(Duration::from_secs(5)).unwrap();
    raw.execute(
        "UPDATE coordinator SET epoch = epoch + 1, process_id = 'another'",
        [],
    )
    .unwrap();
    let mut status = None;
    wait_until(Duration::from_secs(15), || {
        status = child.try_wait().unwrap();
        status.is_some()
    });
    if status.is_none() {
        child.kill().unwrap();
        child.wait().unwrap();
    }
    let status = status.expect("the process is still running without its store");
    assert!(!status.success());
}

/// Cost values that overflow together concern one object only.
#[test]
fn one_object_with_extreme_costs_does_not_hide_the_candidates() {
    let f = Fixture::new();
    let c = f.open().unwrap();
    let o = create(&c, b"candidate", "file:a", &[]);
    let mut extreme = cheap_object();
    extreme.memory_cost_per_byte_sec = 1e306;
    c.create_object(&CreateObjectRequest {
        object: extreme,
        payload_b64: None,
        target_backend: None,
        replicate_to: Vec::new(),
    })
    .unwrap();
    let candidates = c.candidates(10, "tester").unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].decision.object_id, o.id);
}

/// Another program that has the payload file open for a moment, without
/// allowing its deletion, only delays the reclaim.
#[cfg(windows)]
#[test]
fn reclaim_waits_for_a_reader_of_the_payload_file() {
    use std::os::windows::fs::OpenOptionsExt;
    let f = Fixture::new();
    let c = f.open().unwrap();
    let o = create(&c, b"read by a scanner", "file:a", &[]);
    let file = std::fs::read_dir(f.dir("file-a"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let reader = std::fs::OpenOptions::new()
        .read(true)
        .share_mode(1) // FILE_SHARE_READ
        .open(file)
        .unwrap();
    let closer = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        drop(reader);
    });
    assert!(reclaim(&c, o.id).unwrap());
    closer.join().unwrap();
    assert_eq!(files_in(&f.dir("file-a")), 0);
}
