//! How Dremio reads SQL, and what it changes: the evidence behind SpelaionDB's reading of the
//! `dremio` engine (SpelaionDB's SDB-472 and ADR-079, point 2). Each test sends statements to a
//! real Dremio OSS through this driver, as SpelaionDB does, and checks what the server made of
//! them.
//!
//! - Strings, names and block comments are standard SQL's: `'…'` with doubled quotes and no
//!   backslash escapes, `"…"` names, comments that do not nest; no dollar quotes, backticks,
//!   brackets or `#` comments.
//! - Two differences from the standard reading: `//` starts a line comment, as `--` does, and
//!   both line comments end at a carriage return as well as at a line feed (Calcite's lexer).
//!   A statement behind either is hidden from a reader that does not know it.
//! - One statement per request, no transactions, no read-only setting, and (in the open source
//!   edition) no users or grants: Dremio has no barrier of its own to make a session read-only.
//!
//! They need `SPELAION_TEST_DREMIO=host:port` (user `spelaion`, password `spelaion123`, made by
//! `ci/services.sh`). Without it they are skipped with a notice, which does not count as tested.

use futures_util::TryStreamExt;
use spelaion_driver_api::{
    ConnectParams, Connection, Driver, DriverError, ExecEvent, ExecOptions, ResultSchema, Secret,
    TlsMode, Value,
};
use spelaion_driver_flightsql::FlightSqlDriver;

async fn dremio() -> Option<Box<dyn Connection>> {
    let Ok(addr) = std::env::var("SPELAION_TEST_DREMIO") else {
        eprintln!("SPELAION_TEST_DREMIO not set: dremio skipped");
        return None;
    };
    let (host, port) = addr.rsplit_once(':').expect("host:port");
    let params = ConnectParams {
        host: host.into(),
        port: port.parse().expect("a port"),
        user: "spelaion".into(),
        password: Some(Secret::new("spelaion123")),
        tls: TlsMode::Disable,
        ..Default::default()
    };
    Some(
        FlightSqlDriver::dremio()
            .connect(&params)
            .await
            .unwrap_or_else(|e| panic!("dremio: {e}")),
    )
}

async fn run(conn: &dyn Connection, sql: &str) -> Result<Vec<ExecEvent>, DriverError> {
    conn.execute(sql, &ExecOptions::default())
        .await?
        .try_collect()
        .await
}

/// The columns' names and the rows, as text, of a statement the server accepts.
async fn query(conn: &dyn Connection, sql: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let events = run(conn, sql)
        .await
        .unwrap_or_else(|e| panic!("{sql:?}\n→ {e}"));
    let mut schema: Option<ResultSchema> = None;
    let mut rows = Vec::new();
    for event in events {
        match event {
            ExecEvent::Columns(s) => schema = Some((*s).clone()),
            ExecEvent::Batch(batch) => {
                let columns = &schema.as_ref().expect("columns come first").columns;
                for r in 0..batch.num_rows() {
                    rows.push(
                        (0..batch.num_columns())
                            .map(|c| {
                                Value::from_array(batch.column(c), r, columns[c].logical)
                                    .expect("a cell")
                                    .to_string()
                            })
                            .collect(),
                    );
                }
            }
            ExecEvent::Notice(_) | ExecEvent::Done { .. } => {}
        }
    }
    let schema = schema.unwrap_or_else(|| panic!("{sql:?}: no result"));
    let names = schema.columns.iter().map(|c| c.name.clone()).collect();
    (names, rows)
}

/// The server's message for a statement it refuses.
async fn refused(conn: &dyn Connection, sql: &str) -> String {
    match run(conn, sql).await {
        Err(DriverError::Database { message, .. }) => message,
        other => panic!("{sql:?}: expected the server to refuse it, got {other:?}"),
    }
}

/// A table of this test's own in `$scratch`, the source a new Dremio can write to.
fn scratch(test: &str) -> String {
    format!("$scratch.reading_{test}_{}", std::process::id())
}

async fn exists(conn: &dyn Connection, table: &str) -> bool {
    let name = table.trim_start_matches("$scratch.");
    let (_, rows) = query(
        conn,
        &format!(
            "SELECT count(*) AS n FROM INFORMATION_SCHEMA.\"TABLES\" \
             WHERE TABLE_SCHEMA = '$scratch' AND TABLE_NAME = '{name}'"
        ),
    )
    .await;
    rows[0][0] != "0"
}

#[tokio::test]
async fn strings_and_names_are_standard_sql() {
    let Some(conn) = dremio().await else { return };
    let conn = conn.as_ref();
    // A quote is doubled; a backslash is a character like any other, also before a quote.
    let (_, rows) = query(conn, "SELECT 'a''b' AS s").await;
    assert_eq!(rows[0][0], "a'b");
    let (_, rows) = query(conn, "SELECT 'C:\\data\\' AS s").await;
    assert_eq!(rows[0][0], "C:\\data\\");
    refused(conn, "SELECT 'a\\'b' AS s").await;
    // A name is in double quotes, a `"` doubled; a `;` inside one is part of it.
    let (names, _) = query(conn, "SELECT 1 AS \"x\"\"y\", 2 AS \"a;b\"").await;
    assert_eq!(names, ["x\"y", "a;b"]);
    let (_, rows) = query(conn, "SELECT 'it''s; here' AS s").await;
    assert_eq!(rows[0][0], "it's; here");
    // No other quoting: backticks, brackets, dollar quotes and `E'…'` strings are refused.
    for sql in [
        "SELECT 1 AS `x`",
        "SELECT 1 AS [x]",
        "SELECT $$a; b$$ AS s",
        "SELECT $t$a$t$ AS s",
        "SELECT E'a\\nb' AS s",
    ] {
        refused(conn, sql).await;
    }
    // A string does not continue on the same line, and a name does not hold a line break.
    refused(conn, "SELECT 'a' 'b' AS s").await;
    let (_, rows) = query(conn, "SELECT 'a' -- c\n'b' AS s").await;
    assert_eq!(rows[0][0], "ab");
    refused(conn, "SELECT 1 AS \"a\nb\"").await;
}

#[tokio::test]
async fn block_comments_do_not_nest_and_hash_is_no_comment() {
    let Some(conn) = dremio().await else { return };
    let conn = conn.as_ref();
    let (names, _) = query(conn, "SELECT /* a ; comment */ 1 AS a -- b; DROP TABLE c").await;
    assert_eq!(names, ["a"]);
    // The first `*/` ends the comment, so `still */` is code.
    refused(conn, "SELECT /* outer /* inner */ still */ 1 AS a").await;
    refused(conn, "SELECT 1 AS a # not a comment").await;
    // `/*+` is a hint, which Dremio does not take.
    refused(conn, "SELECT 1 AS a /*+ a hint; */").await;
}

#[tokio::test]
async fn a_double_slash_starts_a_line_comment() {
    let Some(conn) = dremio().await else { return };
    let conn = conn.as_ref();
    // What follows `//` up to the end of the line is a comment, a quote and a `;` included.
    let (names, _) = query(conn, "SELECT 1 AS a // it's; DROP TABLE c").await;
    assert_eq!(names, ["a"]);
    let (names, _) = query(conn, "SELECT 1 AS a // it's\n, 2 AS b").await;
    assert_eq!(names, ["a", "b"]);
    let (names, _) = query(conn, "// it's a comment\nSELECT 1 AS a").await;
    assert_eq!(names, ["a"]);
    // Inside a string or a name it is text; a single `/` is a division.
    let (names, rows) = query(conn, "SELECT '//' AS s, 1 AS \"//x\"").await;
    assert_eq!(names, ["s", "//x"]);
    assert_eq!(rows[0][0], "//");
    let (_, rows) = query(conn, "SELECT 4/2 AS q").await;
    assert_eq!(rows[0][0], "2");
}

#[tokio::test]
async fn line_comments_end_at_a_carriage_return() {
    let Some(conn) = dremio().await else { return };
    let conn = conn.as_ref();
    for sql in [
        "SELECT 1 AS a -- c\r, 2 AS b",
        "SELECT 1 AS a // c\r, 2 AS b",
        "SELECT 1 AS a -- c\r\n, 2 AS b",
    ] {
        let (names, _) = query(conn, sql).await;
        assert_eq!(names, ["a", "b"], "{sql:?}");
    }
    // A form feed is white space; a no-break space is not.
    let (names, _) = query(conn, "SELECT 1 AS a,\u{c}2 AS b").await;
    assert_eq!(names, ["a", "b"]);
    refused(conn, "SELECT 1 AS a,\u{a0}2 AS b").await;
}

/// The two differences hide a whole statement from the standard reading, which takes the text
/// after the `'` for a string, or the line after `--` for a comment, and reads `SELECT` or no
/// statement at all. Dremio drops the table.
#[tokio::test]
async fn a_statement_behind_a_line_comment_runs() {
    let Some(conn) = dremio().await else { return };
    let conn = conn.as_ref();
    let table = scratch("hidden");
    for sql in [
        format!("// '\nDROP TABLE {table} --'"),
        format!("-- c\rDROP TABLE {table} /*\nSELECT 1 */"),
    ] {
        query(conn, &format!("CREATE TABLE {table} (id INT)")).await;
        assert!(exists(conn, &table).await);
        query(conn, &sql).await;
        assert!(!exists(conn, &table).await, "{sql:?}");
    }
}

#[tokio::test]
async fn one_statement_per_request() {
    let Some(conn) = dremio().await else { return };
    let conn = conn.as_ref();
    let message = refused(conn, "SELECT 1 AS a; SELECT 2 AS b").await;
    assert!(message.contains("single statement"), "{message}");
    refused(conn, "SELECT 1 AS a; -- c\r; SELECT 2 AS b").await;
    // A `;` at the end, or two, ends the one statement.
    for sql in ["SELECT 1 AS a;", "SELECT 1 AS a;;", "SELECT 1 AS a; -- c"] {
        let (names, _) = query(conn, sql).await;
        assert_eq!(names, ["a"], "{sql:?}");
    }
}

/// Nothing a session or a user can set makes Dremio refuse changes: no transactions, no
/// read-only setting, and no users or grants in the open source edition.
#[tokio::test]
async fn there_is_no_barrier_to_make_a_session_read_only() {
    let Some(conn) = dremio().await else { return };
    let conn = conn.as_ref();
    for sql in [
        "BEGIN",
        "START TRANSACTION READ ONLY",
        "SET TRANSACTION READ ONLY",
        "COMMIT",
        "ROLLBACK",
    ] {
        refused(conn, sql).await;
    }
    let (_, rows) = query(
        conn,
        "SELECT count(*) AS n FROM sys.options \
         WHERE lower(name) LIKE '%read%only%' OR lower(name) LIKE '%readonly%'",
    )
    .await;
    assert_eq!(rows[0][0], "0");
    for sql in [
        "CREATE USER reading_ro SET PASSWORD 'Reading-ro-1'",
        "GRANT SELECT ON SYSTEM TO USER reading_ro",
    ] {
        let message = refused(conn, sql).await;
        assert!(message.contains("Enterprise Edition"), "{sql}: {message}");
    }
}

/// What changes data, a table's shape or the server's settings. The first word says it, with
/// `INSERT … WITH` (a `WITH` in front of `INSERT` is refused).
#[tokio::test]
async fn what_changes_data() {
    let Some(conn) = dremio().await else { return };
    let conn = conn.as_ref();
    let table = scratch("changes");
    let copy = scratch("copy");
    query(conn, &format!("CREATE TABLE {table} (id INT)")).await;
    query(conn, &format!("INSERT INTO {table} VALUES (1)")).await;
    query(
        conn,
        &format!("INSERT INTO {table} WITH a AS (SELECT 2 AS id) SELECT id FROM a"),
    )
    .await;
    refused(
        conn,
        &format!("WITH a AS (SELECT 3 AS id) INSERT INTO {table} SELECT id FROM a"),
    )
    .await;
    query(conn, &format!("UPDATE {table} SET id = 4 WHERE id = 2")).await;
    query(conn, &format!("DELETE FROM {table} WHERE id = 1")).await;
    let (_, rows) = query(conn, &format!("SELECT id FROM {table}")).await;
    assert_eq!(rows, [["4"]]);
    query(
        conn,
        &format!("ALTER TABLE {table} ADD COLUMNS (extra INT)"),
    )
    .await;
    query(
        conn,
        &format!("CREATE TABLE {copy} AS SELECT * FROM {table}"),
    )
    .await;
    let (_, rows) = query(conn, &format!("SELECT count(*) AS n FROM {copy}")).await;
    assert_eq!(rows, [["1"]]);
    query(conn, &format!("DROP TABLE {copy}")).await;
    query(conn, &format!("TRUNCATE TABLE {table}")).await;
    let (_, rows) = query(conn, &format!("SELECT count(*) AS n FROM {table}")).await;
    assert_eq!(rows, [["0"]]);
    query(conn, &format!("DROP TABLE {table}")).await;
    assert!(!exists(conn, &table).await);
    // A session's settings, and functions, which every session then sees.
    query(conn, "ALTER SESSION SET \"planner.slice_target\" = 1000").await;
    query(conn, "ALTER SESSION RESET ALL").await;
    let function = format!("reading_f_{}", std::process::id());
    query(
        conn,
        &format!("CREATE FUNCTION {function} (x INT) RETURNS INT RETURN x + 1"),
    )
    .await;
    let (_, rows) = query(conn, &format!("SELECT {function}(1) AS v")).await;
    assert_eq!(rows, [["2"]]);
    query(conn, &format!("DROP FUNCTION {function}")).await;
}
