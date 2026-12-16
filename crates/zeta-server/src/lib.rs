//! The Zeta server (stage 1: a single node).
//!
//! Structure:
//! - One **writer thread** owns all writes. It drains a bounded queue and
//!   applies everything waiting in one durable commit (group commit), so
//!   one fsync serves many requests.
//! - **Reads** run directly on the connection's task against a storage
//!   snapshot, concurrently with writes.
//! - Every queue is bounded. A full write queue rejects new writes with
//!   `Overloaded` immediately (R-LAT-2). Each request carries a deadline;
//!   work whose deadline has passed is dropped, not executed (R-API-3).
//! - Per connection, at most `max_inflight_per_conn` requests run at once.
//!   Beyond that the server stops reading the socket, which pushes back on
//!   the client through TCP.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, oneshot};
use zeta_core::{Db, DbOptions, Error, IndexDef, ScanRequest, WriteOp, WriteOutcome};
use zeta_proto::{self as wire, HEADER_LEN, Header, MAX_FRAME_BODY, MSG_REQUEST, MSG_RESPONSE, pb};

#[derive(Clone, Debug)]
pub struct Config {
    pub listen: SocketAddr,
    pub data: PathBuf,
    pub db: DbOptions,
    /// Capacity of the write queue in front of the writer thread.
    pub write_queue: usize,
    /// Most write operations applied in one commit.
    pub max_batch: usize,
    pub max_inflight_per_conn: usize,
    /// Deadline for requests that do not set one.
    pub default_timeout: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            listen: "127.0.0.1:7400".parse().expect("valid address"),
            data: PathBuf::from("zeta.redb"),
            db: DbOptions::default(),
            write_queue: 8192,
            max_batch: 1024,
            max_inflight_per_conn: 1024,
            default_timeout: Duration::from_secs(5),
        }
    }
}

enum Job {
    Op(WriteOp),
    CreateKeyspace(String, Vec<IndexDef>),
    CreateIndex(String, IndexDef),
}

enum Reply {
    Write(WriteOutcome),
    Ok,
}

struct WriteJob {
    job: Job,
    deadline: Instant,
    reply: oneshot::Sender<Result<Reply, Error>>,
}

struct Ctx {
    db: Arc<Db>,
    writes: mpsc::Sender<WriteJob>,
    cfg: Config,
}

/// A running server.
pub struct Server {
    pub addr: SocketAddr,
    accept: tokio::task::JoinHandle<()>,
}

impl Server {
    /// Open the database, start the writer thread and accept connections.
    pub async fn start(cfg: Config) -> Result<Server, Error> {
        let db = Arc::new(Db::open_file(&cfg.data, cfg.db.clone())?);
        let listener = TcpListener::bind(cfg.listen)
            .await
            .map_err(|e| Error::Unavailable(e.to_string()))?;
        let addr = listener
            .local_addr()
            .map_err(|e| Error::Unavailable(e.to_string()))?;
        let writes = spawn_writer(db.clone(), cfg.write_queue, cfg.max_batch);
        let ctx = Arc::new(Ctx { db, writes, cfg });
        let accept = tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, _)) => {
                        tokio::spawn(handle_conn(stream, ctx.clone()));
                    }
                    Err(e) => {
                        eprintln!("accept failed: {e}");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        });
        Ok(Server { addr, accept })
    }

    pub fn stop(self) {
        self.accept.abort();
    }
}

fn spawn_writer(db: Arc<Db>, queue: usize, max_batch: usize) -> mpsc::Sender<WriteJob> {
    let (tx, mut rx) = mpsc::channel::<WriteJob>(queue);
    std::thread::Builder::new()
        .name("zeta-writer".into())
        .spawn(move || {
            let mut jobs: Vec<WriteJob> = Vec::with_capacity(max_batch);
            while let Some(first) = rx.blocking_recv() {
                jobs.push(first);
                while jobs.len() < max_batch {
                    match rx.try_recv() {
                        Ok(j) => jobs.push(j),
                        Err(_) => break,
                    }
                }
                process(&db, &mut jobs);
            }
        })
        .expect("spawn writer thread");
    tx
}

/// Apply a drained group of jobs in arrival order. Consecutive data writes
/// share one commit; catalog changes commit on their own.
fn process(db: &Db, jobs: &mut Vec<WriteJob>) {
    let now = Instant::now();
    let mut ops = Vec::new();
    let mut replies = Vec::new();
    for j in jobs.drain(..) {
        if j.deadline <= now {
            let _ = j.reply.send(Err(Error::DeadlineExceeded));
            continue;
        }
        match j.job {
            Job::Op(op) => {
                ops.push(op);
                replies.push(j.reply);
            }
            admin => {
                flush(db, &mut ops, &mut replies);
                let r = match admin {
                    Job::CreateKeyspace(name, idx) => db.create_keyspace(&name, &idx),
                    Job::CreateIndex(ks, idx) => db.create_index(&ks, &idx),
                    Job::Op(_) => unreachable!("handled above"),
                };
                let _ = j.reply.send(r.map(|_| Reply::Ok));
            }
        }
    }
    flush(db, &mut ops, &mut replies);
}

fn flush(
    db: &Db,
    ops: &mut Vec<WriteOp>,
    replies: &mut Vec<oneshot::Sender<Result<Reply, Error>>>,
) {
    if ops.is_empty() {
        return;
    }
    match db.write_batch(ops) {
        Ok(results) => {
            for (r, reply) in results.into_iter().zip(replies.drain(..)) {
                let _ = reply.send(r.map(Reply::Write));
            }
        }
        Err(e) => {
            for reply in replies.drain(..) {
                let _ = reply.send(Err(e.clone()));
            }
        }
    }
    ops.clear();
}

async fn handle_conn(stream: TcpStream, ctx: Arc<Ctx>) {
    let _ = stream.set_nodelay(true);
    let (rd, mut wr) = stream.into_split();
    let mut rd = BufReader::with_capacity(64 << 10, rd);
    let (resp_tx, mut resp_rx) =
        mpsc::channel::<(u64, pb::Response)>(ctx.cfg.max_inflight_per_conn);
    let writer = tokio::spawn(async move {
        let mut buf = BytesMut::with_capacity(64 << 10);
        while let Some((id, resp)) = resp_rx.recv().await {
            wire::encode_frame(&mut buf, id, MSG_RESPONSE, &resp);
            // Coalesce whatever else is ready into the same write.
            while buf.len() < (256 << 10) {
                match resp_rx.try_recv() {
                    Ok((id, resp)) => wire::encode_frame(&mut buf, id, MSG_RESPONSE, &resp),
                    Err(_) => break,
                }
            }
            if wr.write_all(&buf).await.is_err() {
                return;
            }
            buf.clear();
        }
    });
    let inflight = Arc::new(Semaphore::new(ctx.cfg.max_inflight_per_conn));
    let mut hdr = [0u8; HEADER_LEN];
    loop {
        if rd.read_exact(&mut hdr).await.is_err() {
            break;
        }
        let h = Header::decode(&hdr);
        if h.msg_type != MSG_REQUEST || h.len as usize > MAX_FRAME_BODY {
            break; // protocol violation: drop the connection
        }
        let mut body = vec![0u8; h.len as usize];
        if rd.read_exact(&mut body).await.is_err() {
            break;
        }
        let Ok(permit) = inflight.clone().acquire_owned().await else {
            break;
        };
        let ctx = ctx.clone();
        let resp_tx = resp_tx.clone();
        tokio::spawn(async move {
            let resp = handle_request(&ctx, Bytes::from(body)).await;
            let _ = resp_tx.send((h.request_id, resp)).await;
            drop(permit);
        });
    }
    drop(resp_tx);
    let _ = writer.await;
}

fn err(e: Error) -> pb::Response {
    pb::Response {
        result: Some(pb::response::Result::Error(wire::error_to_pb(&e))),
    }
}

async fn handle_request(ctx: &Ctx, body: Bytes) -> pb::Response {
    match execute(ctx, body).await {
        Ok(r) => r,
        Err(e) => err(e),
    }
}

async fn execute(ctx: &Ctx, body: Bytes) -> Result<pb::Response, Error> {
    use pb::request::Op;
    use pb::response::Result as R;
    let req = pb::Request::decode(body)
        .map_err(|e| Error::InvalidArgument(format!("undecodable request: {e}")))?;
    let timeout = if req.timeout_ms == 0 {
        ctx.cfg.default_timeout
    } else {
        Duration::from_millis(req.timeout_ms as u64)
    };
    let deadline = Instant::now() + timeout;
    let op = req
        .op
        .ok_or_else(|| Error::InvalidArgument("request without an operation".into()))?;
    let job = match op {
        Op::Get(g) => {
            let pk = wire::tuple_from_pb(g.pk)?;
            let rec = ctx.db.get(&g.keyspace, &pk)?;
            return Ok(pb::Response {
                result: Some(R::Get(pb::GetResponse {
                    record: rec.map(wire::record_to_pb),
                })),
            });
        }
        Op::GetBy(g) => {
            let key = wire::tuple_from_pb(g.key)?;
            let rec = ctx.db.get_by(&g.keyspace, &g.index, &key)?;
            return Ok(pb::Response {
                result: Some(R::Get(pb::GetResponse {
                    record: rec.map(wire::record_to_pb),
                })),
            });
        }
        Op::Scan(s) => {
            let req = ScanRequest {
                keyspace: s.keyspace,
                index: if s.index.is_empty() {
                    None
                } else {
                    Some(s.index)
                },
                start: wire::bound_from_pb(s.start)?,
                end: wire::bound_from_pb(s.end)?,
                reverse: s.reverse,
                limit: s.limit,
                cursor: if s.cursor.is_empty() {
                    None
                } else {
                    Some(s.cursor.to_vec())
                },
            };
            let page = ctx.db.scan(&req)?;
            let items = page
                .items
                .into_iter()
                .map(|i| pb::ScanItem {
                    key: Some(wire::tuple_to_pb(&i.key)),
                    record: Some(wire::record_to_pb(i.record)),
                })
                .collect();
            return Ok(pb::Response {
                result: Some(R::Scan(pb::ScanResponse {
                    items,
                    cursor: page.cursor.map(Bytes::from).unwrap_or_default(),
                })),
            });
        }
        Op::CreateKeyspace(c) => Job::CreateKeyspace(
            c.name,
            c.indexes.into_iter().map(wire::index_def_from_pb).collect(),
        ),
        Op::CreateIndex(c) => Job::CreateIndex(
            c.keyspace,
            wire::index_def_from_pb(
                c.index
                    .ok_or_else(|| Error::InvalidArgument("missing index".into()))?,
            ),
        ),
        Op::Put(p) => Job::Op(WriteOp::Put {
            keyspace: p.keyspace,
            pk: wire::tuple_from_pb(p.pk)?,
            value: p.value.to_vec(),
            keys: if p.replace_keys {
                Some(wire::keys_from_pb(p.keys)?)
            } else {
                None
            },
            cond: wire::cond_from_pb(p.cond)?,
        }),
        Op::AddKeys(a) => Job::Op(WriteOp::AddKeys {
            keyspace: a.keyspace,
            pk: wire::tuple_from_pb(a.pk)?,
            keys: wire::keys_from_pb(a.keys)?,
            cond: wire::cond_from_pb(a.cond)?,
        }),
        Op::RemoveKeys(r) => Job::Op(WriteOp::RemoveKeys {
            keyspace: r.keyspace,
            pk: wire::tuple_from_pb(r.pk)?,
            keys: wire::keys_from_pb(r.keys)?,
            cond: wire::cond_from_pb(r.cond)?,
        }),
        Op::Delete(d) => Job::Op(WriteOp::Delete {
            keyspace: d.keyspace,
            pk: wire::tuple_from_pb(d.pk)?,
            cond: wire::cond_from_pb(d.cond)?,
        }),
    };
    let (tx, rx) = oneshot::channel();
    ctx.writes
        .try_send(WriteJob {
            job,
            deadline,
            reply: tx,
        })
        .map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => Error::Overloaded,
            mpsc::error::TrySendError::Closed(_) => Error::Unavailable("writer stopped".into()),
        })?;
    match rx
        .await
        .map_err(|_| Error::Unavailable("writer dropped the request".into()))??
    {
        Reply::Write(w) => Ok(pb::Response {
            result: Some(R::Write(wire::write_outcome_to_pb(w))),
        }),
        Reply::Ok => Ok(pb::Response {
            result: Some(R::Ok(pb::Empty {})),
        }),
    }
}
