// Copyright 2024 KipData/KiteSQL
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! INSERT, REPLACE, UPDATE and DELETE over tables linked by foreign keys, then a check that every
//! child key is NULL or has its parent, the invariant SQLite's e_fkey-11 checks after random
//! statements. A child left without its parent stays so, so one check after the statements finds
//! it at a fraction of the cost of a check after each. The check scans the tables, while KiteSQL enforces a foreign key
//! through the child and parent indexes, so an index an action left without a row lets its parent
//! go and shows up as a child without its parent.
//!
//! The schema mixes RESTRICT with the CASCADE, SET NULL and SET DEFAULT actions of ON DELETE and
//! ON UPDATE, a chain (p, c, g), a self reference (s) and several paths from p to the same rows.
//! An ON UPDATE CASCADE goes on from p through `c.pid` into k, and an ON DELETE SET NULL of
//! `c.pid` goes on into k as well. `p.cpid` closes a cycle (p, c, p), so an UPDATE of several p
//! rows can have its cascade change a row it has yet to read. The default of `s.cid` is a key the
//! statements may delete, so SET DEFAULT can find its parent gone. Every statement runs in its own
//! transaction, so a rejected one leaves nothing behind and the check holds after errors too. Any
//! failed check, panic, timeout or OOM is a bug; `Err` results are expected and ignored.
//!
//! Set `KITESQL_FUZZ_DEBUG=1` to print every statement before it runs.

#![no_main]

use kite_sql::db::{DataBaseBuilder, Database};
use kite_sql::errors::DatabaseError;
use kite_sql::storage::lmdb::LmdbStorage;
use libfuzzer_sys::arbitrary::{self, Unstructured};
use libfuzzer_sys::fuzz_target;
use std::sync::OnceLock;

const SCHEMA: &[&str] = &[
    "create table p(id int primary key, k int unique, cpid int, index (cpid))",
    "create table c(id int primary key, \
     pid int unique references p(id) on delete set null on update cascade, \
     pkey int references p(k) on update set null, index (pkey))",
    "create table g(id int primary key, \
     cid int references c(id) on delete cascade on update cascade, \
     pkey int references p(k) on delete set null on update cascade, index (cid), index (pkey))",
    "create table s(id int primary key, up int references s(id) on delete cascade, \
     pid int references p(id) on delete cascade on update set null, \
     cid int default 0 references c(id) on delete set default on update set default, \
     index (up), index (pid), index (cid))",
    "create table k(id int primary key, \
     cpid int references c(pid) on delete cascade on update cascade, \
     pkey int references p(k) on update cascade, index (cpid), index (pkey))",
    "alter table p add foreign key (cpid) references c(pid) on delete set null on update cascade",
];
/// The columns after `id` of each table, in the order an INSERT fills them.
const COLUMNS: &[(&str, &[&str])] = &[
    ("p", &["k", "cpid"]),
    ("c", &["pid", "pkey"]),
    ("g", &["cid", "pkey"]),
    ("s", &["up", "pid", "cid"]),
    ("k", &["cpid", "pkey"]),
];
/// Children before parents, so emptying them meets no RESTRICT or SET DEFAULT foreign key.
const TABLES: &[&str] = &["g", "s", "k", "c", "p"];
/// The foreign keys, as (child, column, parent, parent column).
const FOREIGN_KEYS: &[(&str, &str, &str, &str)] = &[
    ("c", "pid", "p", "id"),
    ("c", "pkey", "p", "k"),
    ("g", "cid", "c", "id"),
    ("g", "pkey", "p", "k"),
    ("s", "up", "s", "id"),
    ("s", "pid", "p", "id"),
    ("s", "cid", "c", "id"),
    ("k", "cpid", "c", "pid"),
    ("k", "pkey", "p", "k"),
    ("p", "cpid", "c", "pid"),
];
const MAX_ID: usize = 8;
const MAX_STATEMENTS: usize = 32;

struct Gen<'a, 'b> {
    u: &'a mut Unstructured<'b>,
}

impl Gen<'_, '_> {
    fn below(&mut self, n: usize) -> arbitrary::Result<usize> {
        // Exhausted input yields 0, which is always the simplest choice.
        self.u.choose_index(n)
    }

    /// A key, or NULL; ids and keys share one small range so they collide often.
    fn value(&mut self) -> arbitrary::Result<String> {
        Ok(match self.below(MAX_ID + 1)? {
            MAX_ID => "null".to_string(),
            value => value.to_string(),
        })
    }

    fn statement(&mut self) -> arbitrary::Result<String> {
        let (table, columns) = COLUMNS[self.below(COLUMNS.len())?];
        let id = self.below(MAX_ID)?;
        Ok(match self.below(6)? {
            kind @ (0 | 1) => {
                let values = columns
                    .iter()
                    .map(|_| self.value())
                    .collect::<arbitrary::Result<Vec<_>>>()?;
                // REPLACE changes an existing row in place, so it runs the ON UPDATE actions.
                let verb = if kind == 0 { "insert" } else { "replace" };
                format!("{verb} into {table} values ({id}, {})", values.join(", "))
            }
            2 => {
                let column = columns[self.below(columns.len())?];
                let value = self.value()?;
                let op = ["=", "<", ">="][self.below(3)?];
                format!("update {table} set {column} = {value} where id {op} {id}")
            }
            3 => {
                let new_id = self.below(MAX_ID)?;
                format!("update {table} set id = {new_id} where id = {id}")
            }
            4 => format!("delete from {table} where id = {id}"),
            _ => {
                let op = ["<", ">=", "<>"][self.below(3)?];
                format!("delete from {table} where id {op} {id}")
            }
        })
    }
}

fuzz_target!(|data: &[u8]| {
    let mut u = Unstructured::new(data);
    let mut g = Gen { u: &mut u };
    let mut statements = Vec::new();
    for _ in 0..g.below(MAX_STATEMENTS).unwrap_or(0) + 1 {
        match g.statement() {
            Ok(sql) => statements.push(sql),
            Err(_) => break,
        }
    }

    DB.with(|db| {
        for table in TABLES {
            run(db, &format!("delete from {table}")).expect("reset fuzz table");
        }
        for sql in &statements {
            let _ = run(db, sql);
        }
        check(db, &statements);
    });
});

thread_local! {
    // One database per process, reused by every input (tables are emptied
    // before each input).
    static DB: Database<LmdbStorage> = open_db();
}

fn open_db() -> Database<LmdbStorage> {
    let path = std::env::temp_dir().join(format!("kitesql-fuzz-fk_dml-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let mut db = DataBaseBuilder::path(path)
        .lmdb_no_sync(true)
        .build_lmdb()
        .expect("lmdb database");
    for ddl in SCHEMA {
        db.ddl(ddl).expect("fixed fuzz schema");
    }
    db
}

fn check(db: &Database<LmdbStorage>, statements: &[String]) {
    for &(child, column, parent, parent_column) in FOREIGN_KEYS {
        let sql = format!(
            "select x.id from {child} x left join {parent} y on y.{parent_column} = x.{column} \
             where x.{column} is not null and y.{parent_column} is null"
        );
        if rows(db, &sql) != 0 {
            panic!(
                "a child key has no parent:\n  {sql};\nafter:\n  {};",
                statements.join(";\n  ")
            );
        }
    }
}

/// The rows of a check query, which must run.
fn rows(db: &Database<LmdbStorage>, sql: &str) -> usize {
    run(db, sql).unwrap_or_else(|err| panic!("check query failed: {sql}: {err}"))
}

/// Runs `sql` to completion and returns its row count.
fn run(db: &Database<LmdbStorage>, sql: &str) -> Result<usize, DatabaseError> {
    // Printed before running so a crashing statement is still visible.
    if debug() {
        eprintln!("{sql};");
    }
    let mut iter = db.run(sql)?;
    let mut rows = 0;
    while iter.next_tuple(|_, _| ())?.is_some() {
        rows += 1;
    }
    iter.done()?;
    Ok(rows)
}

fn debug() -> bool {
    static DEBUG: OnceLock<bool> = OnceLock::new();
    *DEBUG.get_or_init(|| std::env::var_os("KITESQL_FUZZ_DEBUG").is_some())
}
