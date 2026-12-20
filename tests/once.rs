//! Each statement goes to the server once, as a query request, and never again (SpelaionDB's
//! ADR-079, point 7, and its AGENTS.md: after a lost connection nothing the user ran is run
//! again, and an error does not prove the first request changed nothing).
//!
//! The server here is a Flight SQL server of the test's own, on this machine, that counts every
//! call it receives: what a real server would do with the statement does not matter, only how
//! many times, and as which request, it arrives. They need no service and always run.

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::datatypes::Schema;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::sql::server::{FlightSqlService, PeekableFlightDataStream};
use arrow_flight::sql::{
    CommandStatementQuery, CommandStatementUpdate, ProstMessageExt, TicketStatementQuery,
};
use arrow_flight::{Action, FlightDescriptor, FlightEndpoint, FlightInfo, PutResult, Ticket};
use futures_util::{Stream, TryStreamExt};
use prost::Message;
use spelaion_driver_api::{
    ConnectParams, Connection, Driver, DriverError, ExecEvent, ExecOptions, TlsMode,
};
use spelaion_driver_flightsql::FlightSqlDriver;
use tokio::sync::Notify;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

/// What the server received, call by call.
#[derive(Default)]
struct Seen {
    /// The text of every `CommandStatementQuery`, in order.
    queries: Vec<String>,
    /// The text of every `CommandStatementUpdate`.
    updates: Vec<String>,
    /// The statement of every ticket whose results were asked for.
    results: Vec<String>,
    /// Every other `DoPut`, and every action, by what it was.
    other: Vec<String>,
}

/// How the server answers a statement.
#[derive(Clone, Copy)]
enum Answer {
    /// An empty result, at once.
    Empty,
    /// It refuses it, as a server that takes changes only as update requests does.
    RefuseOnQuery,
    /// It accepts it and the connection then goes: the server stops before it answers.
    DropAfterAccepting,
    /// It answers `Unavailable` to an `UPDATE` when asked to run it, and runs anything else:
    /// Dremio's answer to a query it cancelled for exceeding its memory limits.
    UnavailableOnQuery,
    /// The same, when asked for the results (`DoGet`), which is where Dremio sends it.
    UnavailableOnResults,
}

#[derive(Clone)]
struct Counting {
    seen: Arc<Mutex<Seen>>,
    answer: Answer,
    /// Told when a statement has arrived and the server should go (`DropAfterAccepting`).
    accepted: Arc<Notify>,
}

const REFUSAL: &str = "this server runs changes only as update requests (CommandStatementUpdate)";

/// Dremio's words for a query it cancelled for exceeding its memory limits.
const OVER_MEMORY: &str =
    "Query was cancelled because it exceeded the memory limits set by the administrator.";

fn empty_info() -> Result<FlightInfo, Status> {
    FlightInfo::new()
        .try_with_schema(&Schema::empty())
        .map_err(|e| Status::internal(e.to_string()))
}

#[tonic::async_trait]
impl FlightSqlService for Counting {
    type FlightService = Counting;

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.seen.lock().unwrap().queries.push(query.query.clone());
        let over_memory = query.query.starts_with("UPDATE");
        match self.answer {
            Answer::Empty => Ok(Response::new(empty_info()?)),
            Answer::RefuseOnQuery => Err(Status::invalid_argument(REFUSAL)),
            Answer::UnavailableOnQuery if over_memory => Err(Status::unavailable(OVER_MEMORY)),
            Answer::UnavailableOnResults if over_memory => {
                // Its results are read with the statement's ticket, refused there.
                let ticket = TicketStatementQuery {
                    statement_handle: query.query.into_bytes().into(),
                };
                Ok(Response::new(empty_info()?.with_endpoint(
                    FlightEndpoint::new().with_ticket(Ticket::new(ticket.as_any().encode_to_vec())),
                )))
            }
            Answer::UnavailableOnQuery | Answer::UnavailableOnResults => {
                Ok(Response::new(empty_info()?))
            }
            Answer::DropAfterAccepting => {
                self.accepted.notify_one();
                // The server is stopped from outside while this waits: no answer ever comes.
                std::future::pending().await
            }
        }
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        self.seen
            .lock()
            .unwrap()
            .results
            .push(String::from_utf8_lossy(&ticket.statement_handle).into_owned());
        Err(Status::unavailable(OVER_MEMORY))
    }

    async fn do_put_statement_update(
        &self,
        update: CommandStatementUpdate,
        _request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        self.seen.lock().unwrap().updates.push(update.query);
        Ok(0)
    }

    async fn do_put_fallback(
        &self,
        _request: Request<PeekableFlightDataStream>,
        message: arrow_flight::sql::Any,
    ) -> Result<Response<<Self as FlightService>::DoPutStream>, Status> {
        self.seen
            .lock()
            .unwrap()
            .other
            .push(format!("DoPut {}", message.type_url));
        let none: Pin<Box<dyn Stream<Item = Result<PutResult, Status>> + Send>> =
            Box::pin(futures_util::stream::empty());
        Ok(Response::new(none))
    }

    async fn do_action_fallback(
        &self,
        request: Request<Action>,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let action = request.into_inner().r#type;
        self.seen
            .lock()
            .unwrap()
            .other
            .push(format!("action {action}"));
        Err(Status::unimplemented(action))
    }

    async fn do_get_fallback(
        &self,
        _request: Request<Ticket>,
        message: arrow_flight::sql::Any,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        self.seen
            .lock()
            .unwrap()
            .other
            .push(format!("DoGet {}", message.type_url));
        Err(Status::unimplemented("no results here"))
    }
}

/// A counting server on a port of this machine, reached through a relay the test can cut.
struct Running {
    /// The relay's address: what the plugin connects to.
    addr: SocketAddr,
    seen: Arc<Mutex<Seen>>,
    accepted: Arc<Notify>,
    /// Every connection the relay carries; cutting it drops them all.
    relayed: Arc<Mutex<tokio::task::JoinSet<()>>>,
}

impl Running {
    async fn start(answer: Answer) -> Self {
        let seen = Arc::new(Mutex::new(Seen::default()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a port");
        let server: SocketAddr = listener.local_addr().unwrap();
        let accepted = Arc::new(Notify::new());
        let service = Counting {
            seen: seen.clone(),
            answer,
            accepted: accepted.clone(),
        };
        tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(FlightServiceServer::new(service))
                .serve_with_incoming(TcpIncoming::from(listener))
                .await;
        });
        // The relay: each connection the plugin opens is carried to the server, until cut.
        let relay = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a port");
        let addr = relay.local_addr().unwrap();
        let relayed = Arc::new(Mutex::new(tokio::task::JoinSet::new()));
        let carrying = relayed.clone();
        tokio::spawn(async move {
            while let Ok((mut client, _)) = relay.accept().await {
                let Ok(mut upstream) = tokio::net::TcpStream::connect(server).await else {
                    continue;
                };
                carrying.lock().unwrap().spawn(async move {
                    let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
                });
            }
        });
        Self {
            addr,
            seen,
            accepted,
            relayed,
        }
    }

    /// Every connection between the plugin and the server breaks at once, as when the server
    /// crashes or the route goes. The server itself stays, and still counts what reaches it.
    fn cut(&self) {
        self.relayed.lock().unwrap().abort_all();
    }

    async fn connect(&self, driver: &FlightSqlDriver) -> Box<dyn Connection> {
        driver
            .connect(&ConnectParams {
                host: "127.0.0.1".into(),
                port: self.addr.port(),
                tls: TlsMode::Disable,
                ..Default::default()
            })
            .await
            .expect("connects to the counting server")
    }
}

async fn run(connection: &dyn Connection, sql: &str) -> Result<Vec<ExecEvent>, DriverError> {
    connection
        .execute(sql, &ExecOptions::default())
        .await?
        .try_collect()
        .await
}

/// The engines of this plugin: the same code, each checked.
fn drivers() -> [FlightSqlDriver; 3] {
    [
        FlightSqlDriver::generic(),
        FlightSqlDriver::dremio(),
        FlightSqlDriver::gizmosql(),
    ]
}

/// Reads, changes and definitions alike go out as `CommandStatementQuery`, each once: the
/// plugin never chooses `CommandStatementUpdate` by what a statement looks like, and never
/// sends anything else for a statement.
#[tokio::test]
async fn every_statement_goes_once_as_a_query_request_never_as_an_update() {
    let statements = [
        "SELECT 1",
        "INSERT INTO t VALUES (1)",
        "UPDATE t SET a = 2",
        "DELETE FROM t",
        "CREATE TABLE u (a INT)",
        "DROP TABLE u",
        "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE",
    ];
    for driver in drivers() {
        let server = Running::start(Answer::Empty).await;
        let connection = server.connect(&driver).await;
        for sql in statements {
            let events = run(connection.as_ref(), sql)
                .await
                .unwrap_or_else(|e| panic!("{}: {sql}: {e}", driver.engine()));
            assert!(
                matches!(events.last(), Some(ExecEvent::Done { .. })),
                "{}: {sql}: {events:?}",
                driver.engine()
            );
        }
        let seen = server.seen.lock().unwrap();
        assert_eq!(seen.queries, statements, "{}", driver.engine());
        assert!(
            seen.updates.is_empty(),
            "{}: {:?}",
            driver.engine(),
            seen.updates
        );
        assert!(
            seen.other.is_empty(),
            "{}: {:?}",
            driver.engine(),
            seen.other
        );
    }
}

/// A server that refuses a change on the query request: its error reaches SpelaionDB as the
/// server said it, and the text is not sent again, as an update request or otherwise.
#[tokio::test]
async fn a_change_refused_on_the_query_request_is_reported_and_not_sent_again() {
    for driver in drivers() {
        let server = Running::start(Answer::RefuseOnQuery).await;
        let connection = server.connect(&driver).await;
        let error = run(connection.as_ref(), "INSERT INTO t VALUES (1)")
            .await
            .expect_err("the server refused it");
        match &error {
            DriverError::Database { message, .. } => {
                assert!(message.contains(REFUSAL), "{}: {error}", driver.engine())
            }
            other => panic!("{}: not the server's error: {other:?}", driver.engine()),
        }
        // Whatever the plugin might do later, it does not do it now: give it the time.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let seen = server.seen.lock().unwrap();
        assert_eq!(
            seen.queries,
            ["INSERT INTO t VALUES (1)"],
            "{}",
            driver.engine()
        );
        assert!(
            seen.updates.is_empty(),
            "{}: {:?}",
            driver.engine(),
            seen.updates
        );
        assert!(
            seen.other.is_empty(),
            "{}: {:?}",
            driver.engine(),
            seen.other
        );
        // The connection stays usable: a refusal is not a lost connection.
        assert!(!connection.is_closed(), "{}", driver.engine());
    }
}

/// A server whose connection drops after it has accepted a statement: the plugin reports the
/// connection as lost, and the server saw the statement once. Nothing is sent again, on its own
/// while the server is still there to receive it, nor when the connection is asked to run
/// something else.
#[tokio::test]
async fn a_connection_lost_after_a_statement_was_accepted_sends_nothing_again() {
    for driver in drivers() {
        let server = Running::start(Answer::DropAfterAccepting).await;
        let connection = server.connect(&driver).await;
        let accepted = server.accepted.clone();
        let sql = "UPDATE accounts SET balance = balance - 100 WHERE id = 7";
        let running = run(connection.as_ref(), sql);
        tokio::pin!(running);
        // The server takes the statement, then the connection goes before it answers.
        tokio::select! {
            outcome = &mut running => panic!("{}: answered before it was dropped: {outcome:?}", driver.engine()),
            () = accepted.notified() => {}
        }
        server.cut();
        let error = tokio::time::timeout(Duration::from_secs(30), running)
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "{}: the lost connection was never reported",
                    driver.engine()
                )
            })
            .expect_err("the connection was lost");
        assert!(
            matches!(error, DriverError::Connection(_)),
            "{}: not reported as a lost connection: {error:?}",
            driver.engine()
        );
        assert!(connection.is_closed(), "{}: still open", driver.engine());

        // The server is still reachable through the relay, and still counting: nothing reaches
        // it again, on its own or when the lost connection is asked to run something else.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let again = run(connection.as_ref(), "SELECT 1").await;
        assert!(
            matches!(again, Err(DriverError::Connection(_))),
            "{}: a lost connection ran something: {again:?}",
            driver.engine()
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        let seen = server.seen.lock().unwrap();
        assert_eq!(seen.queries, [sql], "{}", driver.engine());
        assert!(
            seen.updates.is_empty(),
            "{}: {:?}",
            driver.engine(),
            seen.updates
        );
        assert!(
            seen.other.is_empty(),
            "{}: {:?}",
            driver.engine(),
            seen.other
        );
    }
}

/// A server that answers a statement with `Unavailable`, as Dremio does for a query it cancelled
/// for exceeding its memory limits, whether it says so when asked to run the statement or when
/// asked for its results: the plugin reports the server's error and keeps the connection, the
/// statement is not sent again, and the next statement runs on the same connection (SDB-553).
#[tokio::test]
async fn unavailable_from_the_server_is_its_error_and_the_connection_stays() {
    for answer in [Answer::UnavailableOnQuery, Answer::UnavailableOnResults] {
        for driver in drivers() {
            let server = Running::start(answer).await;
            let connection = server.connect(&driver).await;
            let sql = "UPDATE big SET a = a + 1";
            let error = run(connection.as_ref(), sql)
                .await
                .expect_err("the server cancelled it");
            match &error {
                DriverError::Database { code, message, .. } => {
                    assert_eq!(code.as_deref(), Some("Unavailable"), "{}", driver.engine());
                    assert_eq!(message, OVER_MEMORY, "{}", driver.engine());
                }
                other => panic!("{}: not the server's error: {other:?}", driver.engine()),
            }
            assert!(!connection.is_closed(), "{}: closed", driver.engine());
            tokio::time::sleep(Duration::from_millis(300)).await;
            let events = run(connection.as_ref(), "SELECT 1")
                .await
                .unwrap_or_else(|e| panic!("{}: the next statement: {e}", driver.engine()));
            assert!(
                matches!(events.last(), Some(ExecEvent::Done { .. })),
                "{}: {events:?}",
                driver.engine()
            );
            let seen = server.seen.lock().unwrap();
            assert_eq!(seen.queries, [sql, "SELECT 1"], "{}", driver.engine());
            let results: &[&str] = match answer {
                Answer::UnavailableOnResults => &[sql],
                Answer::UnavailableOnQuery
                | Answer::Empty
                | Answer::RefuseOnQuery
                | Answer::DropAfterAccepting => &[],
            };
            assert_eq!(seen.results, results, "{}", driver.engine());
            assert!(
                seen.updates.is_empty(),
                "{}: {:?}",
                driver.engine(),
                seen.updates
            );
            assert!(
                seen.other.is_empty(),
                "{}: {:?}",
                driver.engine(),
                seen.other
            );
        }
    }
}
