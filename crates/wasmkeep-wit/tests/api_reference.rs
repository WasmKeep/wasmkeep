//! Generates the API reference (`docs/reference/api.md`) from the WIT
//! package, and fails when the checked-in page is out of date.
//!
//! Regenerate with:
//!
//! ```text
//! WASMKEEP_BLESS=1 cargo nextest run -p wasmkeep-wit --test api_reference
//! ```

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use wit_parser::{
    Docs, Function, Interface, Resolve, Type, TypeDefKind, TypeId, WorldItem, WorldKey,
};

/// Each WIT function's name in every SDK: Rust, TypeScript, Python, Go, C, Zig.
/// A new function in the WIT fails `every_function_has_sdk_names` until it is
/// listed here (and implemented in the SDKs). `gap:NAME`: that SDK does not
/// have it, for the reason of that gap in `sdks/gaps.txt`.
const SDK_NAMES: &[(&str, [&str; 6])] = &[
    (
        "connect/s3.head",
        [
            "s3::head",
            "s3.head",
            "s3.head",
            "s3.Head",
            "wk_s3_head",
            "wk.s3.head",
        ],
    ),
    (
        "connect/s3.get",
        [
            "s3::get",
            "s3.get",
            "s3.get",
            "s3.Get",
            "wk_s3_get",
            "wk.s3.get",
        ],
    ),
    (
        "connect/s3.put",
        [
            "s3::put",
            "s3.put",
            "s3.put",
            "s3.Put",
            "wk_s3_put",
            "wk.s3.put",
        ],
    ),
    (
        "connect/s3.delete",
        [
            "s3::delete",
            "s3.delete",
            "s3.delete",
            "s3.Delete",
            "wk_s3_delete",
            "wk.s3.delete",
        ],
    ),
    (
        "connect/s3.list",
        [
            "s3::list",
            "s3.list",
            "s3.list",
            "s3.List",
            "wk_s3_list",
            "wk.s3.list",
        ],
    ),
    (
        "connect/s3.link-download",
        [
            "s3::link_download",
            "s3.linkDownload",
            "s3.link_download",
            "s3.LinkDownload",
            "wk_s3_link_download",
            "wk.s3.linkDownload",
        ],
    ),
    (
        "connect/s3.link-upload",
        [
            "s3::link_upload",
            "s3.linkUpload",
            "s3.link_upload",
            "s3.LinkUpload",
            "wk_s3_link_upload",
            "wk.s3.linkUpload",
        ],
    ),
    // Connectors (ADR 0032), each in a module of its own.
    (
        "connect/postgres.query",
        [
            "pg::query",
            "pg.query",
            "pg.query",
            "pg.Query",
            "wk_pg_query",
            "wk.pg.query",
        ],
    ),
    (
        "connect/postgres.exec",
        [
            "pg::exec",
            "pg.exec",
            "pg.exec",
            "pg.Exec",
            "wk_pg_exec",
            "wk.pg.exec",
        ],
    ),
    (
        "connect/postgres.batch",
        [
            "pg::batch",
            "pg.batch",
            "pg.batch",
            "pg.Batch",
            "wk_pg_batch",
            "wk.pg.batch",
        ],
    ),
    (
        "connect/redis.command",
        [
            "redis::command",
            "redis.command",
            "redis.command",
            "redis.Command",
            "wk_redis_command",
            "wk.redis.command",
        ],
    ),
    (
        "connect/redis.pipeline",
        [
            "redis::pipeline",
            "redis.pipeline",
            "redis.pipeline",
            "redis.Pipeline",
            "wk_redis_pipeline",
            "wk.redis.pipeline",
        ],
    ),
    (
        "connect/redis.atomic",
        [
            "redis::atomic",
            "redis.atomic",
            "redis.atomic",
            "redis.Atomic",
            "wk_redis_atomic",
            "wk.redis.atomic",
        ],
    ),
    // PostgreSQL transactions across calls (ADR 0032, section 6).
    (
        "connect/postgres-transactions.begin",
        [
            "pg::begin",
            "pg.begin",
            "pg_transactions.begin",
            "pg.Begin",
            "wk_pg_begin",
            "wk.pg.begin",
        ],
    ),
    (
        "connect/postgres-transactions.transaction.query",
        [
            "pg::Transaction::query",
            "Transaction.query",
            "Transaction.query",
            "pg.Transaction.Query",
            "wk_pg_tx_query",
            "wk.pg.Transaction.query",
        ],
    ),
    (
        "connect/postgres-transactions.transaction.exec",
        [
            "pg::Transaction::exec",
            "Transaction.exec",
            "Transaction.exec",
            "pg.Transaction.Exec",
            "wk_pg_tx_exec",
            "wk.pg.Transaction.exec",
        ],
    ),
    (
        "connect/postgres-transactions.transaction.commit",
        [
            "pg::Transaction::commit",
            "Transaction.commit",
            "Transaction.commit",
            "pg.Transaction.Commit",
            "wk_pg_commit",
            "wk.pg.Transaction.commit",
        ],
    ),
    (
        "connect/postgres-transactions.transaction.rollback",
        [
            "pg::Transaction::rollback",
            "Transaction.rollback",
            "Transaction.rollback",
            "pg.Transaction.Rollback",
            "wk_pg_rollback",
            "wk.pg.Transaction.rollback",
        ],
    ),
    // MySQL (`@wasmkeep/sdk/mysql`) and NATS (`@wasmkeep/sdk/nats`).
    (
        "connect/mysql.query",
        [
            "mysql::query",
            "mysql.query",
            "mysql.query",
            "mysql.Query",
            "wk_mysql_query",
            "wk.mysql.query",
        ],
    ),
    (
        "connect/mysql.exec",
        [
            "mysql::exec",
            "mysql.exec",
            "mysql.exec",
            "mysql.Exec",
            "wk_mysql_exec",
            "wk.mysql.exec",
        ],
    ),
    (
        "connect/mysql.batch",
        [
            "mysql::batch",
            "mysql.batch",
            "mysql.batch",
            "mysql.Batch",
            "wk_mysql_batch",
            "wk.mysql.batch",
        ],
    ),
    (
        "connect/nats.publish",
        [
            "nats::publish",
            "nats.publish",
            "nats.publish, nats.publish_to_stream",
            "nats.Publish, nats.PublishToStream",
            "wk_nats_publish, wk_nats_publish_to_stream",
            "wk.nats.publish, wk.nats.publishToStream",
        ],
    ),
    (
        "connect/nats.request",
        [
            "nats::request",
            "nats.request",
            "nats.request",
            "nats.Request",
            "wk_nats_request",
            "wk.nats.request",
        ],
    ),
    // Files (ADR 0030): Rust and TypeScript first, TypeScript without
    // streams.
    (
        "blobs.head",
        [
            "blobs::head",
            "blobs.head",
            "blobs.head",
            "blobs.Head",
            "wk_blobs_head",
            "wk.blobs.head",
        ],
    ),
    (
        "blobs.get",
        [
            "blobs::get",
            "blobs.get",
            "blobs.get",
            "blobs.Get",
            "wk_blobs_get",
            "wk.blobs.get",
        ],
    ),
    (
        "blobs.put",
        [
            "blobs::put",
            "blobs.put",
            "blobs.put",
            "blobs.Put",
            "wk_blobs_put",
            "wk.blobs.put",
        ],
    ),
    (
        "blobs.open-read",
        [
            "blobs::open_read",
            "blobs.openRead",
            "blobs.open_read",
            "blobs.OpenRead",
            "wk_blobs_open_read",
            "wk.blobs.openRead",
        ],
    ),
    (
        "blobs.open-write",
        [
            "blobs::open_write",
            "blobs.openWrite",
            "blobs.open_write",
            "blobs.OpenWrite",
            "wk_blobs_open_write",
            "wk.blobs.openWrite",
        ],
    ),
    (
        "blobs.upload.body",
        [
            "blobs::Writer::write (io::Write)",
            "blobs.Writer.write",
            "blobs.Writer.write",
            "blobs.Writer.Write",
            "wk_blobs_write",
            "wk.blobs.Writer.write",
        ],
    ),
    (
        "blobs.upload.finish",
        [
            "blobs::Writer::finish",
            "blobs.Writer.finish",
            "blobs.Writer.finish",
            "blobs.Writer.Finish",
            "wk_blobs_writer_finish",
            "wk.blobs.Writer.finish",
        ],
    ),
    (
        "blobs.delete",
        [
            "blobs::delete",
            "blobs.delete",
            "blobs.delete",
            "blobs.Delete",
            "wk_blobs_delete",
            "wk.blobs.delete",
        ],
    ),
    (
        "blobs.list",
        [
            "blobs::list, blobs::list_all",
            "blobs.list, blobs.listAll",
            "blobs.list, blobs.list_all",
            "blobs.List, blobs.ListAll",
            "wk_blobs_list, wk_blobs_list_all",
            "wk.blobs.list, wk.blobs.listAll",
        ],
    ),
    (
        "blobs.link-download",
        [
            "blobs::link_download",
            "blobs.linkDownload",
            "blobs.link_download",
            "blobs.LinkDownload",
            "wk_blobs_link_download",
            "wk.blobs.linkDownload",
        ],
    ),
    (
        "blobs.link-upload",
        [
            "blobs::link_upload",
            "blobs.linkUpload",
            "blobs.link_upload",
            "blobs.LinkUpload",
            "wk_blobs_link_upload",
            "wk.blobs.linkUpload",
        ],
    ),
    // Exports: what an actor implements.
    (
        "on-init",
        [
            "Actor::on_init",
            "init()",
            "Actor.init",
            "Actor.Init",
            "wk_init",
            "pub fn init",
        ],
    ),
    (
        "on-alarm",
        [
            "Actor::on_alarm",
            "alarm()",
            "Actor.alarm",
            "Actor.Alarm",
            "wk_alarm",
            "pub fn alarm",
        ],
    ),
    (
        "on-websocket-open",
        [
            "Actor::on_websocket_open",
            "websocket.open()",
            "Actor.websocket_open",
            "Actor.Open",
            "wk_ws_open",
            "pub fn wsOpen",
        ],
    ),
    (
        "on-websocket-message",
        [
            "Actor::on_websocket_message",
            "websocket.message()",
            "Actor.websocket_message",
            "Actor.Message",
            "wk_ws_message",
            "pub fn wsMessage",
        ],
    ),
    (
        "on-websocket-close",
        [
            "Actor::on_websocket_close",
            "websocket.close()",
            "Actor.websocket_close",
            "Actor.Close",
            "wk_ws_close",
            "pub fn wsClose",
        ],
    ),
    // Imports: what an actor can call.
    (
        "storage.exec",
        [
            "storage::exec",
            "storage.exec",
            "storage.exec",
            "wasmkeep.Exec",
            "wk_exec",
            "wk.exec",
        ],
    ),
    (
        "storage.exec-durable",
        [
            "storage::exec_durable",
            "storage.execDurable",
            "storage.exec_durable",
            "wasmkeep.ExecDurable",
            "wk_exec_durable",
            "wk.execDurable",
        ],
    ),
    (
        "storage.query",
        [
            "storage::query",
            "storage.query",
            "storage.query",
            "wasmkeep.Query",
            "wk_query",
            "wk.query",
        ],
    ),
    (
        "storage.delete-self",
        [
            "storage::delete_self",
            "storage.deleteSelf",
            "storage.delete_self",
            "wasmkeep.DeleteSelf",
            "wk_delete_self",
            "wk.deleteSelf",
        ],
    ),
    (
        "storage.delete-self-durable",
        [
            "storage::delete_self_durable",
            "storage.deleteSelfDurable",
            "storage.delete_self_durable",
            "wasmkeep.DeleteSelfDurable",
            "wk_delete_self_durable",
            "wk.deleteSelfDurable",
        ],
    ),
    (
        "storage.flush",
        [
            "storage::flush",
            "storage.flush",
            "storage.flush",
            "wasmkeep.Flush",
            "wk_flush",
            "wk.flush",
        ],
    ),
    (
        "alarms.set-alarm",
        [
            "alarms::set_alarm",
            "alarms.set",
            "alarms.set",
            "wasmkeep.SetAlarm",
            "wk_alarm_set",
            "wk.setAlarm",
        ],
    ),
    (
        "alarms.get-alarm",
        [
            "alarms::get_alarm",
            "alarms.get",
            "alarms.get",
            "wasmkeep.GetAlarm",
            "wk_alarm_get",
            "wk.getAlarm",
        ],
    ),
    (
        "alarms.clear-alarm",
        [
            "alarms::clear_alarm",
            "alarms.clear",
            "alarms.clear",
            "wasmkeep.ClearAlarm",
            "wk_alarm_clear",
            "wk.clearAlarm",
        ],
    ),
    (
        "actors.call",
        [
            "actors::call",
            "actors.call",
            "actors.call",
            "wasmkeep.Call",
            "wk_call",
            "wk.call",
        ],
    ),
    (
        "actors.self-address",
        [
            "actors::self_address",
            "actors.selfAddress",
            "actors.self_address",
            "wasmkeep.SelfAddress",
            "wk_self_address",
            "wk.selfAddress",
        ],
    ),
    // Adopted SDK by SDK (ADR 0025).
    (
        "calls.call-many",
        [
            "calls::call_many",
            "actors.callMany",
            "actors.call_many",
            "wasmkeep.CallMany",
            "wk_call_many",
            "wk.callMany",
        ],
    ),
    (
        "http-stream.open",
        [
            "http::open",
            "http.open",
            "http_stream.open",
            "wasmkeep.Open",
            "wk_http_open",
            "wk.open",
        ],
    ),
    (
        "http-stream.read",
        [
            "http::Answer::read",
            "http.Answer.read",
            "http_stream.Answer.read",
            "wasmkeep.Answer.Read",
            "wk_http_read",
            "wk.Answer.read",
        ],
    ),
    (
        "http-stream.events",
        [
            "http::Answer::events",
            "http.Answer.events",
            "http_stream.Answer.events",
            "wasmkeep.Answer.Events",
            "wk_http_events",
            "wk.Answer.events",
        ],
    ),
    (
        "http-stream.close",
        [
            "http::Answer::close",
            "http.Answer.close",
            "http_stream.Answer.close",
            "wasmkeep.Answer.Close",
            "wk_http_close",
            "wk.Answer.close",
        ],
    ),
    (
        "webhook.verify",
        [
            "webhook::verify",
            "webhook.verify",
            "webhook.verify",
            "webhook.Verify",
            "wk_webhook_verify",
            "wk.webhook.verify",
        ],
    ),
    (
        "env.get",
        [
            "env::get",
            "env.get",
            "env.get",
            "wasmkeep.Env",
            "wk_env",
            "wk.env",
        ],
    ),
    (
        "websockets.send",
        [
            "websockets::send",
            "sockets.send",
            "sockets.send",
            "wasmkeep.Send, wasmkeep.SendBinary",
            "wk_send, wk_send_binary",
            "wk.send, wk.sendBinary",
        ],
    ),
    (
        "websockets.close",
        [
            "websockets::close",
            "sockets.close",
            "sockets.close",
            "wasmkeep.Close",
            "wk_close",
            "wk.close",
        ],
    ),
    (
        "websockets.connections",
        [
            "websockets::connections",
            "sockets.connections",
            "sockets.connections",
            "wasmkeep.Connections",
            "wk_connections",
            "wk.connections",
        ],
    ),
];

/// The clients' names in every SDK, in the order of [`LANGUAGES`]: a title, the
/// page that explains them, and a row for each call. These are not in the WIT:
/// the SDKs make them of `actors.call`.
#[rustfmt::skip]
const CLIENTS: &[(&str, &str, &[[&str; 6]])] = &[
    ("Key-value", "build/kv-and-queues.md", &[
        ["kv::Client::new", "new kv.Client", "kv.Client", "kv.New", "wk_kv_client", "wk.kv.Client.init"],
        ["kv::Client::get", "kv.Client.get", "kv.Client.get", "kv.Client.Get", "wk_kv_get", "wk.kv.Client.get"],
        ["kv::Client::get_fresh", "kv.Client.getFresh", "kv.Client.get_fresh", "kv.Client.GetFresh", "wk_kv_get_fresh", "wk.kv.Client.getFresh"],
        ["kv::Client::put", "kv.Client.put", "kv.Client.put", "kv.Client.Put", "wk_kv_put", "wk.kv.Client.put"],
        ["kv::Client::put_with", "kv.Client.putWith", "kv.Client.put_with", "kv.Client.PutWith", "wk_kv_put_with", "wk.kv.Client.putWith"],
        ["kv::Client::compare_and_set", "kv.Client.compareAndSet", "kv.Client.compare_and_set", "kv.Client.CompareAndSet", "wk_kv_compare_and_set", "wk.kv.Client.compareAndSet"],
        ["kv::Client::delete", "kv.Client.delete", "kv.Client.delete", "kv.Client.Delete", "wk_kv_delete", "wk.kv.Client.delete"],
        ["kv::Client::delete_if", "kv.Client.deleteIf", "kv.Client.delete_if", "kv.Client.DeleteIf", "wk_kv_delete_if", "wk.kv.Client.deleteIf"],
        ["kv::Client::list", "kv.Client.list", "kv.Client.list", "kv.Client.List", "wk_kv_list", "wk.kv.Client.list"],
        ["kv::Client::with_read_cache", "kv.Client.withReadCache", "kv.Client.with_read_cache", "kv.Client.WithReadCache", "wk_kv_with_read_cache", "wk.kv.Client.withReadCache"],
    ]),
    ("Key-value on a sharded map", "build/kv-and-queues.md", &[
        ["kv::MapClient::new", "new kv.MapClient", "kv.MapClient", "kv.NewMap", "wk_kv_map_client", "wk.kv.MapClient.init"],
        ["kv::MapClient::get", "kv.MapClient.get", "kv.MapClient.get", "kv.MapClient.Get", "wk_kv_map_get", "wk.kv.MapClient.get"],
        ["kv::MapClient::put", "kv.MapClient.put", "kv.MapClient.put", "kv.MapClient.Put", "wk_kv_map_put", "wk.kv.MapClient.put"],
        ["kv::MapClient::put_with", "kv.MapClient.putWith", "kv.MapClient.put_with", "kv.MapClient.PutWith", "wk_kv_map_put_with", "wk.kv.MapClient.putWith"],
        ["kv::MapClient::compare_and_set", "kv.MapClient.compareAndSet", "kv.MapClient.compare_and_set", "kv.MapClient.CompareAndSet", "wk_kv_map_compare_and_set", "wk.kv.MapClient.compareAndSet"],
        ["kv::MapClient::delete", "kv.MapClient.delete", "kv.MapClient.delete", "kv.MapClient.Delete", "wk_kv_map_delete", "wk.kv.MapClient.delete"],
        ["kv::MapClient::delete_if", "kv.MapClient.deleteIf", "kv.MapClient.delete_if", "kv.MapClient.DeleteIf", "wk_kv_map_delete_if", "wk.kv.MapClient.deleteIf"],
        ["kv::MapClient::list", "kv.MapClient.list", "kv.MapClient.list", "kv.MapClient.List", "wk_kv_map_list", "wk.kv.MapClient.list"],
        ["kv::MapClient::last_answered", "kv.MapClient.lastAnswered", "kv.MapClient.last_answered", "kv.MapClient.LastAnswered", "wk_kv_map_last_answered", "wk.kv.MapClient.lastAnswered"],
        ["kv::MapClient::directory_class", "kv.MapClient.directoryClass", "kv.MapClient (directory_class=)", "kv.MapClient.DirectoryClass", "wk_kv_map (names.directory_class)", "wk.kv.MapClient.directoryClass"],
    ]),
    ("Queues", "build/kv-and-queues.md", &[
        ["queue::Client::new", "new queue.Client", "queue.Client", "queue.New", "wk_queue_client", "wk.queue.Client.init"],
        ["queue::Client::send", "queue.Client.send", "queue.Client.send", "queue.Client.Send", "wk_queue_send", "wk.queue.Client.send"],
        ["queue::Client::send_delayed", "queue.Client.sendDelayed", "queue.Client.send_delayed", "queue.Client.SendDelayed", "wk_queue_send_delayed", "wk.queue.Client.sendDelayed"],
        ["queue::Client::send_batch", "queue.Client.sendBatch", "queue.Client.send_batch", "queue.Client.SendBatch", "wk_queue_send_batch", "wk.queue.Client.sendBatch"],
        ["queue::Client::lease", "queue.Client.lease", "queue.Client.lease", "queue.Client.Lease", "wk_queue_lease", "wk.queue.Client.lease"],
        ["queue::Client::ack", "queue.Client.ack", "queue.Client.ack", "queue.Client.Ack", "wk_queue_ack", "wk.queue.Client.ack"],
        ["queue::Client::retry", "queue.Client.retry", "queue.Client.retry", "queue.Client.Retry, queue.Client.RetryAfter", "wk_queue_retry, wk_queue_retry_after", "wk.queue.Client.retry"],
        ["queue::Client::settle", "queue.Client.settle", "queue.Client.settle", "queue.Client.Settle", "wk_queue_settle", "wk.queue.Client.settle"],
        ["queue::Client::stats", "queue.Client.stats", "queue.Client.stats", "queue.Client.Stats", "wk_queue_get_stats", "wk.queue.Client.stats"],
        ["queue::Client::dead_letters", "queue.Client.deadLetters", "queue.Client.dead_letters", "queue.Client.DeadLetters", "wk_queue_get_dead_letters", "wk.queue.Client.deadLetters"],
        ["queue::Client::dead_letters_after", "queue.Client.deadLettersAfter", "queue.Client.dead_letters_after", "queue.Client.DeadLettersAfter", "wk_queue_get_dead_letters_after", "wk.queue.Client.deadLettersAfter"],
        ["queue::Client::delete_dead_letters", "queue.Client.deleteDeadLetters", "queue.Client.delete_dead_letters", "queue.Client.DeleteDeadLetters", "wk_queue_delete_dead_letters", "wk.queue.Client.deleteDeadLetters"],
        ["queue::is_delivery", "queue.isDelivery", "queue.is_delivery", "queue.IsDelivery", "wk_queue_is_delivery", "wk.queue.isDelivery"],
        ["queue::handle_delivery", "queue.handleDelivery", "queue.handle_delivery", "queue.HandleDelivery", "wk_queue_handle_delivery", "wk.queue.handleDelivery"],
    ]),
    ("Workflows", "build/workflows.md", &[
        ["workflow::Client::new", "new workflow.Client", "workflow.Client", "workflow.New", "wk_workflow_client", "wk.workflow.Client.init"],
        ["workflow::Client::start", "workflow.Client.start", "workflow.Client.start", "workflow.Client.Start", "wk_workflow_start", "wk.workflow.Client.start"],
        ["workflow::Client::status", "workflow.Client.status", "workflow.Client.status", "workflow.Client.Status", "wk_workflow_get_status", "wk.workflow.Client.status"],
        ["workflow::Client::send_event", "workflow.Client.sendEvent", "workflow.Client.send_event", "workflow.Client.SendEvent", "wk_workflow_send_event", "wk.workflow.Client.sendEvent"],
        ["workflow::Client::cancel", "workflow.Client.cancel", "workflow.Client.cancel", "workflow.Client.Cancel", "wk_workflow_cancel", "wk.workflow.Client.cancel"],
    ]),
    ("Directories", "adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md", &[
        ["directory::Client::new", "new directory.Client", "directory.Client", "directory.New", "wk_directory_client", "wk.directory.Client.init"],
        ["directory::Client::lookup", "directory.Client.lookup", "directory.Client.lookup", "directory.Client.Lookup", "wk_directory_lookup", "wk.directory.Client.lookup"],
        ["directory::Client::entries", "directory.Client.entries", "directory.Client.entries", "directory.Client.Entries", "wk_directory_entries", "wk.directory.Client.entries"],
        ["directory::point", "directory.point", "directory.point", "directory.Point", "wk_directory_point", "wk.directory.point"],
    ]),
    ("Counting trees", "build/kv-and-queues.md", &[
        ["aggregate::Client::new", "new aggregate.Client", "aggregate.Client", "aggregate.New", "wk_aggregate_client", "wk.aggregate.Client.init"],
        ["aggregate::Client::add", "aggregate.Client.add", "aggregate.Client.add", "aggregate.Client.Add", "wk_aggregate_add", "wk.aggregate.Client.add"],
        ["aggregate::Client::add_durable", "aggregate.Client.addDurable", "aggregate.Client.add_durable", "aggregate.Client.AddDurable", "wk_aggregate_add_durable", "wk.aggregate.Client.addDurable"],
        ["aggregate::Client::read", "aggregate.Client.read", "aggregate.Client.read", "aggregate.Client.Read", "wk_aggregate_read", "wk.aggregate.Client.read"],
        ["aggregate::Client::list", "aggregate.Client.list", "aggregate.Client.list", "aggregate.Client.List", "wk_aggregate_list", "wk.aggregate.Client.list"],
        ["aggregate::Client::setup", "aggregate.Client.setup", "aggregate.Client.setup", "aggregate.Client.Setup", "wk_aggregate_setup", "wk.aggregate.Client.setup"],
        ["aggregate::Client::stats", "aggregate.Client.stats", "aggregate.Client.stats", "aggregate.Client.Stats", "wk_aggregate_get_stats", "wk.aggregate.Client.stats"],
    ]),
    ("Sharded maps: the admin", "build/kv-and-queues.md", &[
        ["shard::Admin::new", "new shard.Admin", "shard.Admin", "shard.NewAdmin", "wk_shard_admin_of", "wk.shard.Admin.init"],
        ["shard::Admin::setup", "shard.Admin.setup", "shard.Admin.setup", "shard.Admin.Setup", "wk_shard_admin_setup", "wk.shard.Admin.setup"],
        ["shard::Admin::split", "shard.Admin.split", "shard.Admin.split", "shard.Admin.Split", "wk_shard_admin_split", "wk.shard.Admin.split"],
        ["shard::Admin::merge", "shard.Admin.merge", "shard.Admin.merge", "shard.Admin.Merge", "wk_shard_admin_merge", "wk.shard.Admin.merge"],
        ["shard::Admin::move_boundary", "shard.Admin.moveBoundary", "shard.Admin.move_boundary", "shard.Admin.MoveBoundary", "wk_shard_admin_move_boundary", "wk.shard.Admin.moveBoundary"],
        ["shard::Admin::cancel", "shard.Admin.cancel", "shard.Admin.cancel", "shard.Admin.Cancel", "wk_shard_admin_cancel", "wk.shard.Admin.cancel"],
        ["shard::Admin::summary", "shard.Admin.summary", "shard.Admin.summary", "shard.Admin.Summary", "wk_shard_admin_summary", "wk.shard.Admin.summary"],
        ["shard::Admin::source", "shard.Admin.source", "shard.Admin.source", "shard.Admin.Source", "wk_shard_admin_source", "wk.shard.Admin.source"],
        ["shard::Admin::sizes", "shard.Admin.sizes", "shard.Admin.sizes", "shard.Admin.Sizes", "wk_shard_admin_sizes", "wk.shard.Admin.sizes"],
        ["shard::Admin::status", "shard.Admin.status", "shard.Admin.status", "shard.Admin.Status", "wk_shard_admin_get_status", "wk.shard.Admin.status"],
        ["shard::Admin::check", "gap:map-repair", "gap:map-repair", "gap:map-repair", "gap:map-repair", "gap:map-repair"],
        ["shard::Admin::repair", "gap:map-repair", "gap:map-repair", "gap:map-repair", "gap:map-repair", "gap:map-repair"],
        ["shard::Admin::policy", "shard.Admin.policy", "shard.Admin.policy", "shard.Admin.Policy", "wk_shard_admin_policy", "wk.shard.Admin.policy"],
        ["shard::Admin::auto", "shard.Admin.auto", "shard.Admin.auto", "shard.Admin.Auto", "wk_shard_admin_auto", "wk.shard.Admin.auto"],
        ["shard::Admin::auto_off", "shard.Admin.autoOff", "shard.Admin.auto_off", "shard.Admin.AutoOff", "wk_shard_admin_auto_off", "wk.shard.Admin.autoOff"],
        ["shard::Admin::advice", "gap:map-repair", "gap:map-repair", "gap:map-repair", "gap:map-repair", "gap:map-repair"],
        ["shard::Admin::clear_aside", "gap:map-repair", "gap:map-repair", "gap:map-repair", "gap:map-repair", "gap:map-repair"],
    ]),
    ("Sharded maps: the operator", "build/kv-and-queues.md", &[
        ["shard::operator::Operator::new", "new shard.Operator", "shard.Operator", "shard.NewOperator", "wk_map_operator_of", "wk.shard.Operator.init"],
        ["shard::operator::Operator::check", "shard.Operator.check", "shard.Operator.check", "shard.Operator.Check", "wk_map_operator_check", "wk.shard.Operator.check"],
        ["shard::operator::Operator::repair", "shard.Operator.repair", "shard.Operator.repair", "shard.Operator.Repair", "wk_map_operator_repair", "wk.shard.Operator.repair"],
        ["shard::operator::Operator::clear_aside", "shard.Operator.clearAside", "shard.Operator.clear_aside", "shard.Operator.ClearAside", "wk_map_operator_clear_aside", "wk.shard.Operator.clearAside"],
    ]),
    ("Big rooms", "build/hot-actors.md", &[
        ["room::Client::new", "new room.Client", "room.Client", "room.New", "wk_room_client", "wk.room.Client.init"],
        ["room::Client::publish", "room.Client.publish", "room.Client.publish", "room.Client.Publish", "wk_room_publish", "wk.room.Client.publish"],
        ["room::Client::disconnect", "room.Client.disconnect", "room.Client.disconnect", "room.Client.Disconnect", "wk_room_disconnect", "wk.room.Client.disconnect"],
        ["room::Client::history", "room.Client.history", "room.Client.history", "room.Client.History", "wk_room_history", "wk.room.Client.history"],
        ["room::Rooms::serve", "room.serve", "room.serve", "room.Serve", "wk_rooms_serve", "wk.room.serve"],
        ["room::Rooms::disconnect", "room.disconnect", "room.disconnect", "room.Disconnect", "wk_rooms_disconnect", "wk.room.disconnect"],
        ["room::Client::history_json", "room.Client.historyJSON", "room.Client.history_json", "room.Client.HistoryJSON", "wk_room_history_json", "wk.room.Client.historyJson"],
    ]),
    ("Requests out", "build/languages.md", &[
        ["http::fetch", "http.fetch", "http.fetch", "wasmkeep.Fetch", "wk_http_fetch", "wk.fetch"],
        ["http::fetch_all", "http.fetchAll", "http.fetch_all", "wasmkeep.FetchAll", "wk_http_fetch_all", "wk.fetchAll"],
    ]),
    ("Who called", "build/concepts.md#calls-between-actors", &[
        ["front::caller", "caller", "wasmkeep.caller", "wasmkeep.Request.Caller", "wk_get_caller", "wk.Request.caller"],
        ["front::host", "host", "wasmkeep.host", "wasmkeep.Request.Host", "wk_host", "wk.Request.host"],
        ["front::scheme", "scheme", "wasmkeep.scheme", "wasmkeep.Request.Scheme", "wk_scheme", "wk.Request.scheme"],
        ["front::unavailable", "unavailable", "wasmkeep.unavailable", "wasmkeep.Unavailable", "wk_unavailable", "wk.unavailable"],
    ]),
    ("A database kept by one actor", "connect/database.md", &[
        ["db::Client::new", "new db.Client", "db.Client", "db.New", "wk_db_client", "wk.db.Client.init"],
        ["db::Client::migrations", "new db.Client", "db.Client", "db.Client.Migrations", "wk_db", "wk.db.Client.migrations"],
        ["db::Client::migrate", "db.Client.migrate", "db.Client.migrate", "db.Client.Migrate", "wk_db_migrate", "wk.db.Client.migrate"],
        ["db::Client::query", "db.Client.query", "db.Client.query", "db.Client.Query", "wk_db_query", "wk.db.Client.query"],
        ["db::Client::exec", "db.Client.exec", "db.Client.exec", "db.Client.Exec", "wk_db_exec", "wk.db.Client.exec"],
        ["db::Client::batch", "db.Client.batch", "db.Client.batch", "db.Client.Batch", "wk_db_batch", "wk.db.Client.batch"],
        ["db::Client::read", "db.Client.read", "db.Client.read", "db.Client.Read", "wk_db_read", "wk.db.Client.read"],
    ]),
    ("Fronts", "build/concepts.md#the-front", &[
        ["export_front!", "defineFront", "wasmkeep.Front", "wasmkeep.ServeFront", "wk_fetch", "wk.front"],
        ["front::is_websocket", "isWebSocket", "wasmkeep.is_websocket", "wasmkeep.Request.IsWebSocket", "wk_is_websocket", "wk.Request.isWebSocket"],
        ["front::hand_off", "handOff", "wasmkeep.hand_off", "wasmkeep.HandOff", "wk_hand_off", "wk.handOff"],
        ["front::is_channel_handshake", "isChannelHandshake", "wasmkeep.is_channel_handshake", "wasmkeep.Request.IsChannelHandshake", "wk_is_channel_handshake", "wk.Request.isChannelHandshake"],
        ["front::accept_channels", "acceptChannels", "wasmkeep.accept_channels", "wasmkeep.AcceptChannels", "wk_accept_channels", "wk.acceptChannels"],
        ["front::is_channel", "isChannel", "wasmkeep.is_channel", "wasmkeep.Request.IsChannel", "wk_is_channel", "wk.Request.isChannel"],
        ["room::Client::join", "room.Client.join", "room.Client.join", "room.Client.Join", "wk_room_join", "wk.room.Client.join"],
    ]),
    ("Tests in which a node dies", "build/testing.md", &[
        ["test_kit::TestApp", "TestApp", "test_kit.TestApp", "testkit.App", "wk_test_app", "test_kit.App"],
        ["test_kit::TestApp::start", "TestApp.start", "test_kit.TestApp", "testkit.Start", "wk_test_start", "test_kit.App.start"],
        ["test_kit::Request::send_until_answered", "TestApp.fetchUntilAnswered", "test_kit.TestApp.send_until_answered", "testkit.App.SendUntilAnswered", "wk_test_send_until_answered", "test_kit.App.sendUntilAnswered"],
        ["test_kit::TestApp::node_dies", "TestApp.nodeDies", "test_kit.TestApp.node_dies", "testkit.App.NodeDies", "wk_test_node_dies", "test_kit.App.nodeDies"],
        ["test_kit::TestApp::node_dies_now", "TestApp.nodeDiesNow", "test_kit.TestApp.node_dies_now", "testkit.App.NodeDiesNow", "wk_test_node_dies_now", "test_kit.App.nodeDiesNow"],
        ["test_kit::TestApp::deaths", "TestApp.deaths", "test_kit.TestApp.deaths", "testkit.App.Deaths", "wk_test_deaths", "test_kit.App.deaths"],
        ["test_kit::every_death", "everyDeath", "test_kit.every_death", "testkit.EveryDeath", "wk_every_death", "test_kit.everyDeath"],
    ]),
    ("Named steps", "build/named-steps.md", &[
        ["workflow::steps::init_handler", "gap:named-steps", "steps.init_handler", "workflow.InitHandler", "wk_step_init_handler", "wk.workflow.initHandler"],
        ["workflow::steps::handle", "gap:named-steps", "steps.handle", "workflow.Handle", "wk_step_handle", "wk.workflow.handle"],
        ["workflow::steps::Move::next", "gap:named-steps", "steps.next", "workflow.Next", "wk_step_next", "wk.workflow.Step.next"],
        ["workflow::steps::Move::sleep", "gap:named-steps", "steps.sleep", "workflow.Sleep", "wk_step_sleep", "wk.workflow.Step.sleep"],
        ["workflow::steps::Move::wait", "gap:named-steps", "steps.wait", "workflow.Wait", "wk_step_wait", "wk.workflow.Step.wait"],
        ["workflow::steps::Move::Done", "gap:named-steps", "steps.done", "workflow.Done", "wk_step_done", "wk.workflow.Step.done"],
        ["workflow::steps::Move::retry", "gap:named-steps", "steps.retry", "workflow.Retry", "wk_step_retry", "wk.workflow.Step.retry"],
        ["workflow::steps::Move::Fail", "gap:named-steps", "steps.fail", "workflow.Fail", "wk_step_fail", "wk.workflow.Step.fail"],
    ]),
    ("Replay workflows", "build/workflows.md#write-a-workflow", &[
        ["workflow::Run", "workflow.define", "gap:workflow-replay", "gap:workflow-replay", "gap:workflow-replay", "gap:workflow-replay"],
        ["workflow::Run::step", "workflow.Run.step", "gap:workflow-replay", "gap:workflow-replay", "gap:workflow-replay", "gap:workflow-replay"],
        ["workflow::Run::try_step", "workflow.Run.tryStep", "gap:workflow-replay", "gap:workflow-replay", "gap:workflow-replay", "gap:workflow-replay"],
        ["workflow::Run::sleep", "workflow.Run.sleep", "gap:workflow-replay", "gap:workflow-replay", "gap:workflow-replay", "gap:workflow-replay"],
        ["workflow::Run::sleep_until", "workflow.Run.sleepUntil", "gap:workflow-replay", "gap:workflow-replay", "gap:workflow-replay", "gap:workflow-replay"],
        ["workflow::Run::wait_for_event", "workflow.Run.waitForEvent", "gap:workflow-replay", "gap:workflow-replay", "gap:workflow-replay", "gap:workflow-replay"],
    ]),
    ("Typed clients", "build/typed-clients.md", &[
        ["contract!", "defineContract", "gap:typed-clients", "gap:typed-clients", "gap:typed-clients-c", "gap:typed-clients-c"],
        ["client::actor_client", "actorClient", "gap:typed-clients", "gap:typed-clients", "gap:typed-clients-c", "gap:typed-clients-c"],
        ["client::Client::call", "Client.call", "gap:typed-clients", "gap:typed-clients", "gap:typed-clients-c", "gap:typed-clients-c"],
        ["client::Client::batch", "Client.batch", "gap:typed-clients", "gap:typed-clients", "gap:typed-clients-c", "gap:typed-clients-c"],
        ["problem::response", "problemResponse", "gap:typed-clients", "gap:typed-clients", "gap:typed-clients-c", "gap:typed-clients-c"],
    ]),
    ("The classes that serve the patterns", "build/kv-and-queues.md", &[
        ["kv::MappedShard", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes"],
        ["directory::Directory", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes"],
        ["aggregate::Node", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes"],
        ["broadcast::Room", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes"],
        ["broadcast::EdgeActor", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes"],
        ["broadcast::RelayActor", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes"],
        ["broadcast::pusher::handler", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes"],
        ["db::handle", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes"],
        ["db::migrate", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes", "gap:pattern-classes"],
        ["kv::Shard", "gap:store-classes", "gap:store-classes", "gap:store-classes", "gap:store-classes", "gap:store-classes"],
        ["queue::handler::handle", "gap:store-classes", "gap:store-classes", "gap:store-classes", "gap:store-classes", "gap:store-classes"],
    ]),
];

/// The public modules of an SDK that no row above names: the SDK, the module, and
/// where its calls are instead, or why no other SDK has it.
#[rustfmt::skip]
const MODULES: &[(&str, &str, &str)] = &[
    ("Rust", "headers", "the type of a request's headers, which each SDK has beside its requests"),
    ("TypeScript", "http-stream", "imported as `http` for streaming answers"),
    ("TypeScript", "front", "the helpers of the row Fronts, for a front's build"),
    ("TypeScript", "pg-transactions", "`Transaction` of `pg`, apart because it needs a later node"),
    ("TypeScript", "contracts", "the typed clients, for code outside an actor"),
    ("TypeScript", "broadcast", "the client of `room`, under its older name"),
    ("TypeScript", "room-client", "for a browser, whose language is JavaScript"),
    ("TypeScript", "browser", "for a browser, whose language is JavaScript"),
    ("TypeScript", "react", "for a browser, whose language is JavaScript"),
    ("TypeScript", "channels-client", "for a browser, whose language is JavaScript"),
    ("Rust", "jobs", "the calendar that the command and the scheduler share, not for an app: jobs are declared in the project file, the same for every language"),
    ("TypeScript", "test-kit", "the names of the row Tests in which a node dies, for Node and not for a component"),
    ("Python", "front", "the helpers of the row Fronts, which `wasmkeep` has too"),
    ("Python", "headers", "the type of a request's headers, which each SDK has beside its requests"),
    ("Python", "wire", "the bytes of the clients' requests, for the package itself"),
    ("Go", "call", "the types that the clients and `wasmkeep` share"),
];

const LANGUAGES: [&str; 6] = ["Rust", "TypeScript", "Python", "Go", "C", "Zig"];

/// The calls an SDK names otherwise than Rust does, but for how its language
/// writes a name: Rust's name, the SDK, and why. `every_name_is_the_same_word`
/// lets no other through, and the page gives the reasons.
#[rustfmt::skip]
const OTHERWISE: &[(&str, &str, &str)] = &[
    ("Actor::on_websocket_open", "Go", "a field of `wasmkeep.Actor`, whose only connections are WebSockets"),
    ("Actor::on_websocket_open", "C", "`ws` for WebSocket, as short as C names are"),
    ("Actor::on_websocket_open", "Zig", "`ws` for WebSocket, as in the C SDK it is made of"),
    ("Actor::on_websocket_message", "Go", "a field of `wasmkeep.Actor`, whose only connections are WebSockets"),
    ("Actor::on_websocket_message", "C", "`ws` for WebSocket, as short as C names are"),
    ("Actor::on_websocket_message", "Zig", "`ws` for WebSocket, as in the C SDK it is made of"),
    ("Actor::on_websocket_close", "Go", "a field of `wasmkeep.Actor`, whose only connections are WebSockets"),
    ("Actor::on_websocket_close", "C", "`ws` for WebSocket, as short as C names are"),
    ("Actor::on_websocket_close", "Zig", "`ws` for WebSocket, as in the C SDK it is made of"),
    ("export_front!", "TypeScript", "the module's default export is a front, made by `defineFront`"),
    ("export_front!", "Go", "a function that is called, as `Serve` is: Go has no macros"),
    ("export_front!", "C", "the hook itself: a front defines it alone, and is built with -DWK_FRONT"),
    ("export_front!", "Zig", "a function that is called, as `wk.actor` is: Zig has no macros"),
    ("export_front!", "Python", "a class, as `Actor` is, whose `exports` the module exports"),
    ("test_kit::Request::send_until_answered", "TypeScript", "as `fetch`, which it repeats: JavaScript has no request to send"),
    ("test_kit::TestApp::start", "Python", "the class itself: `with TestApp(...) as app`"),
    ("db::Client::migrations", "TypeScript", "an option of the constructor: `new db.Client(address, { migrations })`"),
    ("db::Client::migrations", "Python", "an option of the constructor: `db.Client(address, migrations=[...])`"),
    ("db::Client::migrations", "C", "fields of the client: `.migrations` and `.migration_count`"),
    ("env::get", "Go", "one flat namespace, where `get` alone says nothing: the call is the variable"),
    ("env::get", "C", "one flat namespace, where `get` alone says nothing: the call is the variable"),
    ("env::get", "Zig", "one flat namespace, where `get` alone says nothing: the call is the variable"),
];

/// Where each SDK's code is, for the names above.
const SOURCES: [(&str, &str); 6] = [
    ("crates/wasmkeep-sdk/src", "rs"),
    ("sdks/typescript/src", "ts"),
    ("sdks/python/wasmkeep", "py"),
    ("sdks/go/wasmkeep", "go"),
    ("sdks/c", "h"),
    ("sdks/zig", "zig"),
];

fn repository() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn page_path() -> PathBuf {
    repository().join("docs/reference/api.md")
}

fn load() -> (Resolve, wit_parser::PackageId) {
    let mut resolve = Resolve::default();
    let (package, _) = resolve.push_dir(wasmkeep_wit::WIT_DIR).unwrap();
    (resolve, package)
}

/// WIT syntax for a type.
fn ty(resolve: &Resolve, t: &Type) -> String {
    match t {
        Type::Bool => "bool".into(),
        Type::U8 => "u8".into(),
        Type::U16 => "u16".into(),
        Type::U32 => "u32".into(),
        Type::U64 => "u64".into(),
        Type::S8 => "s8".into(),
        Type::S16 => "s16".into(),
        Type::S32 => "s32".into(),
        Type::S64 => "s64".into(),
        Type::F32 => "f32".into(),
        Type::F64 => "f64".into(),
        Type::Char => "char".into(),
        Type::String => "string".into(),
        Type::ErrorContext => "error-context".into(),
        Type::Id(id) => type_id(resolve, *id),
    }
}

fn type_id(resolve: &Resolve, id: TypeId) -> String {
    let def = &resolve.types[id];
    if let Some(name) = &def.name {
        return name.clone();
    }
    match &def.kind {
        TypeDefKind::List(t) => format!("list<{}>", ty(resolve, t)),
        TypeDefKind::Option(t) => format!("option<{}>", ty(resolve, t)),
        TypeDefKind::Tuple(t) => format!(
            "tuple<{}>",
            t.types
                .iter()
                .map(|t| ty(resolve, t))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        TypeDefKind::Result(r) => {
            let part = |t: &Option<Type>| t.as_ref().map_or("_".to_string(), |t| ty(resolve, t));
            match (&r.ok, &r.err) {
                (None, None) => "result".into(),
                (ok, None) => format!("result<{}>", part(ok)),
                (ok, err) => format!("result<{}, {}>", part(ok), part(err)),
            }
        }
        TypeDefKind::Type(t) => ty(resolve, t),
        TypeDefKind::Handle(wit_parser::Handle::Own(r)) => type_id(resolve, *r),
        TypeDefKind::Handle(wit_parser::Handle::Borrow(r)) => {
            format!("borrow<{}>", type_id(resolve, *r))
        }
        other => panic!("type not supported by the reference generator: {other:?}"),
    }
}

/// A function's name as the reference shows it: a resource's methods as
/// `resource.method`.
fn display_name(f: &Function) -> String {
    match &f.kind {
        wit_parser::FunctionKind::Method(_) | wit_parser::FunctionKind::Static(_) => {
            let resource = f.name.split_once(']').map_or("", |(_, r)| r);
            resource.to_owned()
        }
        _ => f.name.clone(),
    }
}

fn signature(resolve: &Resolve, f: &Function) -> String {
    let params = f
        .params
        .iter()
        .map(|p| format!("{}: {}", p.name, ty(resolve, &p.ty)))
        .collect::<Vec<_>>()
        .join(", ");
    let result = f
        .result
        .as_ref()
        .map_or(String::new(), |r| format!(" -> {}", ty(resolve, r)));
    let fixed = match &f.kind {
        wit_parser::FunctionKind::Static(_) => "static ",
        _ => "",
    };
    format!("{}: {fixed}func({params}){result};", f.item_name())
}

fn docs(out: &mut String, d: &Docs) {
    if let Some(text) = &d.contents {
        out.push_str(text.trim());
        out.push_str("\n\n");
    }
}

/// One line of a doc comment, for table cells.
fn inline(d: &Docs) -> String {
    d.contents
        .as_deref()
        .unwrap_or("")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// The gaps of `sdks/gaps.txt`: each name, its reason (`#N`, an issue, `if-asked`
/// or `not-planned`) and what is missing.
fn gaps() -> BTreeMap<String, (String, String)> {
    let text = std::fs::read_to_string(repository().join("sdks/gaps.txt")).unwrap();
    let words = text
        .lines()
        .map(|l| l.split_whitespace().collect::<Vec<_>>());
    words
        .filter(|w| w.first() == Some(&"gap"))
        .map(|w| (w[1].to_owned(), (w[2].to_owned(), w[3..].join(" "))))
        .collect()
}

/// What the table says of a function an SDK lacks.
fn gap_cell(name: &str) -> String {
    let gaps = gaps();
    let (reason, _) = gaps
        .get(name)
        .unwrap_or_else(|| panic!("sdks/gaps.txt has no gap {name}"));
    reason_cell(reason)
}

fn reason_cell(reason: &str) -> String {
    match reason.strip_prefix('#').map(str::parse::<u32>) {
        Some(Ok(n)) => format!("[not yet](https://github.com/WasmKeep/wasmkeep/issues/{n})"),
        _ if reason == "if-asked" => "if somebody asks".into(),
        _ => "not planned".into(),
    }
}

fn sdk_table(out: &mut String, key: &str) {
    let names = SDK_NAMES
        .iter()
        .find(|(k, _)| *k == key)
        .map_or_else(|| panic!("no SDK names for {key}"), |(_, n)| n);
    names_table(out, &[*names]);
}

/// The clients of the actors that hold the data.
fn clients(out: &mut String) {
    out.push_str(
        "## The clients\n\n\
         What the SDKs make of `actors.call`: the same call by the same name, \
         as each language writes one. A type and a call cannot share a name in \
         C, so a call that gives a `wk_queue_stats` is `wk_queue_get_stats`.\n\n",
    );
    for (title, page, rows) in CLIENTS {
        writeln!(out, "### {title}\n\n[The guide](../{page}).\n").unwrap();
        names_table(out, rows);
    }
    out.push_str(
        "### Names that differ\n\nEvery other name on this page is the same word in every SDK, \
         and CI holds it to that.\n\n| Rust | In | Why |\n| --- | --- | --- |\n",
    );
    for (rust, language, why) in OTHERWISE {
        writeln!(out, "| `{rust}` | {language} | {why} |").unwrap();
    }
    out.push_str(
        "\n### What an SDK does not have\n\nEach row above that says so, and the shared test \
         vectors that an SDK does not read, from `sdks/gaps.txt`.\n\n| | What |\n| --- | --- |\n",
    );
    for (reason, what) in gaps().values() {
        writeln!(out, "| {} | {what} |", reason_cell(reason)).unwrap();
    }
    out.push('\n');
}

fn names_table(out: &mut String, rows: &[[&str; 6]]) {
    out.push_str("| ");
    out.push_str(&LANGUAGES.join(" | "));
    out.push_str(" |\n|");
    out.push_str(&" --- |".repeat(LANGUAGES.len()));
    for names in rows {
        out.push_str("\n|");
        for name in names {
            if let Some(gap) = name.strip_prefix("gap:") {
                write!(out, " {} |", gap_cell(gap)).unwrap();
            } else {
                write!(out, " `{name}` |").unwrap();
            }
        }
    }
    out.push_str("\n\n");
}

fn function(out: &mut String, resolve: &Resolve, f: &Function, key: &str) {
    writeln!(out, "### `{}`\n", display_name(f)).unwrap();
    writeln!(out, "```wit\n{}\n```\n", signature(resolve, f)).unwrap();
    docs(out, &f.docs);
    sdk_table(out, key);
}

fn type_def(out: &mut String, resolve: &Resolve, name: &str, id: TypeId) {
    let def = &resolve.types[id];
    let (kind, rows): (&str, Vec<(String, String)>) = match &def.kind {
        TypeDefKind::Record(r) => (
            "record",
            r.fields
                .iter()
                .map(|f| {
                    (
                        format!("`{}: {}`", f.name, ty(resolve, &f.ty)),
                        inline(&f.docs),
                    )
                })
                .collect(),
        ),
        TypeDefKind::Variant(v) => (
            "variant",
            v.cases
                .iter()
                .map(|c| {
                    let case = match &c.ty {
                        Some(t) => format!("`{}({})`", c.name, ty(resolve, t)),
                        None => format!("`{}`", c.name),
                    };
                    (case, inline(&c.docs))
                })
                .collect(),
        ),
        TypeDefKind::Enum(e) => (
            "enum",
            e.cases
                .iter()
                .map(|c| (format!("`{}`", c.name), inline(&c.docs)))
                .collect(),
        ),
        // `use`d from another interface: documented there.
        TypeDefKind::Type(_) => return,
        // Its methods follow the interface's functions.
        TypeDefKind::Resource => ("resource", Vec::new()),
        other => panic!("type not supported by the reference generator: {other:?}"),
    };
    writeln!(out, "### `{name}` ({kind})\n").unwrap();
    docs(out, &def.docs);
    if rows.is_empty() {
        return;
    }
    let header = if kind == "record" { "Field" } else { "Case" };
    writeln!(out, "| {header} | |\n| --- | --- |").unwrap();
    for (item, doc) in rows {
        writeln!(out, "| {item} | {doc} |").unwrap();
    }
    out.push('\n');
}

fn interface(out: &mut String, resolve: &Resolve, name: &str, iface: &Interface) {
    writeln!(out, "## Interface `{name}`\n").unwrap();
    docs(out, &iface.docs);
    for (type_name, id) in &iface.types {
        type_def(out, resolve, type_name, *id);
    }
    for f in iface.functions.values() {
        function(out, resolve, f, &format!("{name}.{}", display_name(f)));
    }
}

fn generate() -> String {
    let (resolve, package_id) = load();
    let package = &resolve.packages[package_id];
    let world = &resolve.worlds[package.worlds["actor-core"]];
    let mut out = String::new();

    writeln!(
        out,
        "# API reference\n\n\
         <!-- Generated from crates/wasmkeep-wit/wit/actor.wit by \
         crates/wasmkeep-wit/tests/api_reference.rs. Do not edit: run \
         `WASMKEEP_BLESS=1 cargo nextest run -p wasmkeep-wit --test api_reference`. -->\n\n\
         `{}:{}@{}`, the interface between WasmKeep and every actor, in any \
         language. Each entry gives the WIT definition, then its name in each \
         SDK ([Rust](../../crates/wasmkeep-sdk), \
         [TypeScript](../../sdks/typescript), [Python](../../sdks/python), \
         [Go](../../sdks/go), [C](../../sdks/c), [Zig](../../sdks/zig)). The SDKs add conveniences \
         (typed rows, JSON, broadcast); see each SDK's README.\n",
        package.name.namespace,
        package.name.name,
        package.name.version.as_ref().unwrap(),
    )
    .unwrap();
    docs(&mut out, &package.docs);

    writeln!(
        out,
        "## What an actor implements\n\n\
         HTTP requests arrive through the standard `wasi:http/incoming-handler` \
         export (`handle`), which the TypeScript, Python, Go, C and Zig SDKs expose \
         as their `fetch` handler and the Rust SDK as `http::Guest::handle`. \
         The world adds:\n"
    )
    .unwrap();
    for (key, item) in &world.exports {
        let (WorldKey::Name(_), WorldItem::Function(f)) = (key, item) else {
            continue;
        };
        function(&mut out, &resolve, f, &f.name);
    }

    // In the package's order, the one the WIT defines them in, whatever
    // order the world's `include`s give its imports. `wasi:io`, which
    // `blobs` uses, is WASI's: see "Also available".
    let imported: Vec<_> = world
        .imports
        .values()
        .filter_map(|item| match item {
            WorldItem::Interface { id, .. } => Some(*id),
            _ => None,
        })
        .collect();
    for (name, id) in &package.interfaces {
        if name != "types" && imported.contains(id) {
            interface(&mut out, &resolve, name, &resolve.interfaces[*id]);
        }
    }
    // The shared types, last: referenced from the interfaces above.
    let types = &resolve.interfaces[package.interfaces["types"]];
    interface(&mut out, &resolve, "types", types);

    // Connectors: a package of their own (ADR 0032), imported by the same
    // world; a component that calls none imports nothing from it.
    for (_, other) in resolve.packages.iter() {
        if other.name.namespace != "wasmkeep" || other.name.name == package.name.name {
            continue;
        }
        writeln!(
            out,
            "## `{}:{}@{}`\n",
            other.name.namespace,
            other.name.name,
            other.name.version.as_ref().unwrap(),
        )
        .unwrap();
        docs(&mut out, &other.docs);
        for (name, id) in &other.interfaces {
            if imported.contains(id) || name == "types" {
                let shown = format!("{}/{name}", other.name.name);
                interface(&mut out, &resolve, &shown, &resolve.interfaces[*id]);
            }
        }
    }

    clients(&mut out);
    out.push_str(
        r"## Outgoing HTTP

`fetch` and each batch entry give a response or an error. A status such
as 500 is a response. The error keeps its text and adds two fields.

| SDK | Failure | Cut response |
| --- | --- | --- |
| Rust | `http::FetchError { kind, sent, message }` with `http::FetchKind` and `http::Sent` | `r.truncated` |
| TypeScript | `http.FetchError` with `kind`, `sent` and `message` | `r.truncated` |
| Python | `http.FetchError` with `kind`, `sent` and `str(e)` | `r.truncated` |
| Go | `error` holding `*wasmkeep.FetchError` with `Kind`, `Sent` and `Message` | `r.Truncated` |
| C | `wk_http_response` with `kind`, `sent` and `error` when `!ok` | `r.truncated` |
| Zig | On `error.Fetch`, read `wk.lastFetchError().?` and `wk.lastError()`. In a batch use `r.failure().?` and `r.err()`. Details have `kind` and `sent`. | `r.truncated()` |

`sent` is `no` only when no byte of this request left the host. Otherwise
it is `maybe`. Rust uses `Sent::No` and `Sent::Maybe`. A timeout can give
either. [Retry an uncertain write](../build/apis-outside.md#when-the-outcome-is-unknown)
only with the same key and a provider that honours it.

| Kind | Rust | Meaning |
| --- | --- | --- |
| `not-allowed` | `NotAllowed` | Host rules refused the address or port. |
| `unavailable` | `Unavailable` | Lookup, connection or TLS failed, or the host had no slot. |
| `timeout` | `Timeout` | A deadline passed. |
| `unknown-outcome` | `UnknownOutcome` | Broken connection, incomplete reply or other uncertain failure. |
| `invalid-request` | `InvalidRequest` | The request could not be built. |
| `too-large` | `TooLarge` | A size limit or length check failed. |

A response body cut at the requested limit still succeeds. At the limit
the SDK checks for an immediate end without waiting for more data.
`truncated` is true if the end was not confirmed. An exact fit with a
delayed end marker can therefore be flagged. A break before the limit
is an error.

The [shared cases](../../crates/wasmkeep-sdk/src/fetch-vectors.txt) give
the WASI code, kind and sent value for a failed response future on
WasmKeep. Local validation and synchronous rejection happen before any
send. Body and trailer failures are always uncertain. For privacy, a
name with only blocked addresses looks like a failed lookup.

### Stream an answer

Call `open` with the same request options as `fetch`. Check the status
and headers first. Choose raw bytes or server-sent events once. Each call
waits up to 200 ms and takes at most 64 KiB of input. An empty batch means
idle. Only the end marker means the body ended cleanly. Use `fetch` for a
whole answer.

| SDK | Open | One batch | End and cleanup | Failure |
| --- | --- | --- | --- | --- |
| Rust | `http::open(method, url, headers, body, timeout, limit)` | `answer.read()?`, `answer.events()?` | `None`, drop or `close()` | `http::StreamError.bytes_read` |
| TypeScript | Import `* as http` from `@wasmkeep/sdk/http-stream`. Call `http.open(url, options)` | `read()`, `eventBatch()` | `undefined`, `close()` | `StreamError.bytesRead` |
| Python | `from wasmkeep import http_stream as http`, then `http.open(url, ...)` | `read()`, `event_batch()` | `None`, `with` or `close()` | `StreamError.bytes_read` |
| Go | `wasmkeep.Open(url, opts)` | `Read()`, `Events()` | `io.EOF`, defer `Close()` | `*wasmkeep.StreamError` with `BytesRead` |
| C | `wk_http_open(&request, &s)` gives `s.head` | `wk_http_read(&s)`, `wk_http_events(&s)` | `s.done`, `wk_http_close`, always `wk_http_stream_free` | false and `s.bytes_read` |
| Zig | `wk.open(url, options)` | `read()`, `events()` then `batch.next()` | null, `close()`, defer `deinit()` | `error.Fetch`, `wk.lastStreamError().?.bytes_read` |

TypeScript and Python also have synchronous `events()` iterators. C and
Zig borrow the current batch until the next read or free. The host closes
all remaining readers at event end. The 30 s wall and CPU budget still
apply. Deploy readers only once all nodes link `http-stream`.

The host reads UTF-8, skips an initial BOM and comments, and joins data
lines with a newline. A blank line dispatches a block with data. The
default event name is `message`. The last valid `id` (initially empty)
and decimal `retry` in milliseconds (optional u32) carry forward.
There is no reconnect. EOF discards a block without its blank line.
A batch stops at 256 events or about 64 KiB of output.

The request body and the response body each have a 16 MiB cap. A positive
`limit` can lower the response cap. A block can take 64 KiB including
line endings and the blank line. CRLF counts as one byte for this check.
A larger block or body fails with `too-large`. An exact fit can reach EOF.
A failed read closes the stream and drops that batch. Check `kind` and
`sent` as for fetch. The count includes consumed body bytes in that
batch, up to the total limit. A read failure always gives `maybe`.
Switching modes gives `invalid-request`.

",
    );
    out.push_str(
        "## Also available\n\n\
         The `actor` world includes the standard `wasi:http/proxy` world: \
         outbound HTTP (`wasi:http/outgoing-handler`), clocks, randomness and \
         stdio (what an actor writes to stdout and stderr goes to the node's \
         log, line by line, within `--guest-log-rate`), and the `wasi:io` \
         streams `blobs` reads and writes files through. The \
         `wasi:cli` interfaces most standard libraries import are present but \
         empty: no arguments, environment or terminal. `wasi:filesystem` and \
         `wasi:sockets`, which many toolchains import whether or not the code \
         uses them, are linked but reach nothing: no directory is opened to \
         the guest, and every socket and name lookup is refused. A component \
         importing an interface the host does not provide is refused at \
         deploy time.\n",
    );
    out
}

/// Every function in the world, keyed as in `SDK_NAMES`.
fn function_keys() -> BTreeSet<String> {
    let (resolve, package_id) = load();
    let package = &resolve.packages[package_id];
    let world = &resolve.worlds[package.worlds["actor-core"]];
    let mut keys = BTreeSet::new();
    for item in world.exports.values() {
        if let WorldItem::Function(f) = item {
            keys.insert(f.name.clone());
        }
    }
    for item in world.imports.values() {
        if let WorldItem::Interface { id, .. } = item {
            let iface = &resolve.interfaces[*id];
            let Some(owner) = iface.package else {
                continue;
            };
            let owner = &resolve.packages[owner];
            if owner.name.namespace != "wasmkeep" {
                continue;
            }
            // Connectors' interfaces are named with their package
            // (`connect/postgres.query`), as the page heads them.
            let prefix = if iface.package == Some(package_id) {
                String::new()
            } else {
                format!("{}/", owner.name.name)
            };
            for f in iface.functions.values() {
                keys.insert(format!(
                    "{prefix}{}.{}",
                    iface.name.as_deref().unwrap(),
                    display_name(f)
                ));
            }
        }
    }
    keys
}

#[test]
fn every_function_has_sdk_names() {
    let wit = function_keys();
    let listed: BTreeSet<String> = SDK_NAMES.iter().map(|(k, _)| (*k).to_string()).collect();
    let missing: Vec<_> = wit.difference(&listed).collect();
    let stale: Vec<_> = listed.difference(&wit).collect();
    assert!(
        missing.is_empty() && stale.is_empty(),
        "SDK_NAMES out of date: missing {missing:?}, no longer in the WIT {stale:?}"
    );
}

/// The text of every file of an SDK's own code.
fn source(directory: &Path, extension: &str, out: &mut String) {
    for entry in std::fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            source(&path, extension, out);
        } else if path
            .extension()
            // `.d.mts` too: the types of what runs in Node.
            .is_some_and(|e| e == extension || (extension == "ts" && e == "mts"))
        {
            out.push_str(&std::fs::read_to_string(&path).unwrap());
        }
    }
}

/// A name the reference gives is one the SDK has: its last word is in the
/// SDK's code. (Rust's come from the WIT, whose bindings are generated.)
#[test]
fn every_name_is_in_its_sdk() {
    let word = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let generated = function_keys().into_iter().map(|k| {
        let name = k.rsplit('.').next().unwrap();
        name.replace('-', "_")
    });
    let generated: BTreeSet<String> = generated.collect();
    let mut missing = Vec::new();
    for (i, (directory, extension)) in SOURCES.iter().enumerate() {
        let mut text = String::new();
        source(&repository().join(directory), extension, &mut text);
        if *directory == "sdks/go/wasmkeep" {
            for package in [
                "aggregate",
                "blobs",
                "db",
                "directory",
                "kv",
                "mysql",
                "nats",
                "pg",
                "queue",
                "redis",
                "room",
                "s3",
                "shard",
                "testkit",
                "webhook",
                "workflow",
            ] {
                source(
                    &repository().join("sdks/go").join(package),
                    extension,
                    &mut text,
                );
            }
        }
        let words: BTreeSet<&str> = text.split(|c| !word(c)).collect();
        let clients = CLIENTS
            .iter()
            .flat_map(|(title, _, rows)| rows.iter().map(move |names| (title, names)));
        for (key, names) in SDK_NAMES.iter().map(|(k, n)| (k, n)).chain(clients) {
            for name in names[i].split(", ").filter(|n| !n.starts_with("gap:")) {
                let last = name.split(" (").next().unwrap().trim_end_matches("()");
                let last = last.rsplit(|c| !word(c)).next().unwrap();
                if !words.contains(last) && !(i == 0 && generated.contains(last)) {
                    missing.push(format!("{}: {name} ({key})", LANGUAGES[i]));
                }
            }
        }
    }
    assert!(missing.is_empty(), "not in the SDK: {missing:#?}");
}

/// The public modules of an SDK, by the names its calls start with. C has none.
fn modules(language: &str) -> BTreeSet<String> {
    let read = |path: &str| std::fs::read_to_string(repository().join(path)).unwrap();
    let between = |text: &str, before: &str, after: &str| -> Vec<String> {
        let lines = text.lines().filter_map(|l| l.trim().strip_prefix(before));
        lines
            .filter_map(|l| l.split_once(after))
            .map(|(name, _)| name.to_owned())
            .collect()
    };
    let entries = |path: &str| {
        let entries = std::fs::read_dir(repository().join(path)).unwrap();
        entries.map(|e| e.unwrap().path())
    };
    let named = |path: PathBuf| path.file_stem().unwrap().to_str().unwrap().to_owned();
    let found: Vec<String> = match language {
        "Rust" => {
            let text = read("crates/wasmkeep-sdk/src/lib.rs").replace(" {", ";");
            between(&text, "pub mod ", ";")
        }
        "TypeScript" => {
            let mut found = between(
                &read("sdks/typescript/src/index.ts"),
                "export * as ",
                " from",
            );
            let package = read("sdks/typescript/package.json");
            let exports = package.split_once("\"exports\": {").unwrap().1;
            let exports = exports.split_once('}').unwrap().0;
            let keys = exports
                .split(',')
                .filter_map(|e| e.trim().strip_prefix("\"./"));
            found.extend(keys.map(|k| k.split_once('"').unwrap().0.to_owned()));
            found
        }
        "Python" => {
            let files = entries("sdks/python/wasmkeep")
                .filter(|p| p.extension().is_some_and(|e| e == "py"));
            files.map(named).collect()
        }
        "Go" => {
            let packages = entries("sdks/go").filter(|p| {
                p.is_dir()
                    && std::fs::read_dir(p)
                        .unwrap()
                        .any(|e| e.unwrap().path().extension().is_some_and(|e| e == "go"))
            });
            packages.map(named).collect()
        }
        "Zig" => between(
            &read("sdks/zig/wasmkeep.zig"),
            "pub const ",
            " = @import(\"",
        ),
        _ => Vec::new(),
    };
    // Made by a generator, or the SDK itself.
    let own = ["bindings", "wasmkeep", "c", "scripts"];
    let public = found.into_iter();
    public
        .filter(|m| !m.starts_with('_') && !own.contains(&m.as_str()))
        .collect()
}

/// A module of one SDK is in a row of the tables, so that each of the others has it
/// too or says why not, or [`MODULES`] says why it needs none. A list of functions
/// alone does not see a whole module that another SDK lacks.
#[test]
fn every_module_is_in_a_table() {
    let rows = SDK_NAMES
        .iter()
        .map(|(_, names)| names)
        .chain(CLIENTS.iter().flat_map(|(_, _, rows)| rows.iter()));
    let mut named: BTreeSet<(&str, &str)> = BTreeSet::new();
    for names in rows {
        for (language, cell) in LANGUAGES.iter().zip(names) {
            for name in cell.split(", ") {
                let name = name.trim_start_matches("new ").trim_start_matches("wk.");
                named.insert((language, name.split([':', '.']).next().unwrap()));
            }
        }
    }
    let mut apart: BTreeSet<(&str, String)> = MODULES
        .iter()
        .map(|(l, m, _)| (*l, (*m).to_owned()))
        .collect();
    let mut missing = Vec::new();
    for language in LANGUAGES {
        let modules = modules(language);
        assert!(
            language == "C" || modules.len() > 8,
            "{language}: {modules:?}"
        );
        for module in modules {
            let row = named.contains(&(language, module.as_str()));
            if apart.remove(&(language, module.clone())) == row {
                missing.push(format!("{language}: {module}"));
            }
        }
    }
    assert!(
        missing.is_empty() && apart.is_empty(),
        "a module needs a row in CLIENTS or a reason in MODULES, not both: {missing:#?}; \
         a reason for nothing: {apart:?}"
    );
}

/// The letters and digits of a name, without case: `put_with`, `putWith` and
/// `PutWith` are one word.
fn word_of(name: &str) -> String {
    name.chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

/// One call has one name: each SDK's has the words of Rust's in it, written as
/// the language writes one (`set_alarm`, `alarms.set`), or [`OTHERWISE`] says why
/// not.
#[test]
fn every_name_is_the_same_word() {
    let rows = SDK_NAMES
        .iter()
        .map(|(_, names)| names)
        .chain(CLIENTS.iter().flat_map(|(_, _, rows)| rows.iter()));
    let mut otherwise = BTreeSet::new();
    for names in rows {
        let rust = names[0].split([',', ' ']).next().unwrap();
        // A value, or a class of actors, is made as each language makes one.
        let made = |w: &&str| *w == "new" || w.starts_with(|c: char| c.is_ascii_uppercase());
        let Some(word) = rust.rsplit("::").next().filter(|w| !made(w)) else {
            continue;
        };
        for (language, name) in LANGUAGES.iter().zip(names).skip(1) {
            let said = word_of(name);
            let mut words = word.split('_').filter(|w| *w != "on");
            if !name.starts_with("gap:") && !words.all(|w| said.contains(&word_of(w))) {
                otherwise.insert((rust, *language));
            }
        }
    }
    let said: BTreeSet<_> = OTHERWISE.iter().map(|(rust, l, _)| (*rust, *l)).collect();
    let missing: Vec<_> = otherwise.difference(&said).collect();
    let stale: Vec<_> = said.difference(&otherwise).collect();
    assert!(
        missing.is_empty() && stale.is_empty(),
        "another name than Rust's, without a reason: {missing:#?}; a reason for nothing: {stale:#?}"
    );
}

/// A function an SDK lacks has an open issue, or is not planned: no
/// "not yet" without an end (`scripts/check-vectors.py` holds the same of
/// the vector files).
#[test]
fn every_gap_has_an_issue() {
    for (name, (reason, _)) in gaps() {
        let issue = reason.strip_prefix('#').and_then(|n| n.parse().ok());
        assert!(
            ["not-planned", "if-asked"].contains(&reason.as_str())
                || issue.is_some_and(|n: u32| n > 0),
            "sdks/gaps.txt: gap {name} needs an open issue"
        );
    }
}

#[test]
fn api_reference_is_up_to_date() {
    let page = generate();
    let path = page_path();
    if std::env::var_os("WASMKEEP_BLESS").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &page).unwrap();
        return;
    }
    let current = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        current == page,
        "{} is out of date; run WASMKEEP_BLESS=1 cargo nextest run -p wasmkeep-wit --test api_reference",
        path.display()
    );
}

/// A world's imports and exports, by name.
fn items(resolve: &Resolve, world: &str) -> (BTreeSet<String>, BTreeSet<String>) {
    let package = resolve
        .packages
        .iter()
        .find(|(_, p)| p.name.namespace == "wasmkeep" && p.name.name == "actor")
        .map(|(_, p)| p)
        .unwrap();
    let w = &resolve.worlds[package.worlds[world]];
    let name = |k: &WorldKey| match k {
        WorldKey::Name(n) => n.clone(),
        WorldKey::Interface(id) => resolve.id_of(*id).unwrap(),
    };
    (
        w.imports.keys().map(name).collect(),
        w.exports.keys().map(name).collect(),
    )
}

/// The narrow worlds omit `webhook` and `http-stream`. They can also omit `blobs` (and, in the core
/// worlds, the `wasi:io` interfaces only `blobs` brings), less one
/// connector or both (`wasmkeep:connect/types` goes with the last), or
/// less files and connectors: what TypeScript and Python builds target
/// unless the code uses files or a connector. An actor that uses neither
/// imports exactly what it imported before connectors came, so it still
/// links on a node of an earlier release (ADR 0032, section 4); one that
/// uses PostgreSQL alone imports exactly what it imported before Redis
/// came, and one that uses files, PostgreSQL and Redis imports exactly
/// what it imported before MySQL and NATS came.
#[test]
fn the_narrow_worlds_lack_only_files_connectors_webhook_and_http_stream() {
    let (resolve, _) = load();
    let blobs = ["wasmkeep:actor/blobs@0.2.0"];
    let io = [
        "wasi:io/error@0.2.12",
        "wasi:io/poll@0.2.12",
        "wasi:io/streams@0.2.12",
    ];
    let connect = [
        "wasmkeep:connect/types@0.1.0",
        "wasmkeep:connect/postgres@0.1.0",
        "wasmkeep:connect/redis@0.1.0",
        "wasmkeep:connect/mysql@0.1.0",
        "wasmkeep:connect/nats@0.1.0",
        "wasmkeep:connect/s3@0.1.0",
        "wasmkeep:connect/postgres-transactions@0.1.0",
    ];
    let postgres = ["wasmkeep:connect/postgres@0.1.0"];
    let redis = ["wasmkeep:connect/redis@0.1.0"];
    let later = [
        "wasmkeep:connect/mysql@0.1.0",
        "wasmkeep:connect/nats@0.1.0",
        "wasmkeep:connect/s3@0.1.0",
        "wasmkeep:connect/postgres-transactions@0.1.0",
    ];
    let set = |parts: &[&[&str]]| -> BTreeSet<String> {
        parts
            .iter()
            .flat_map(|p| p.iter().map(|s| (*s).to_owned()))
            .collect()
    };
    for (with, without, mut gone) in [
        ("actor", "actor-without-files", set(&[&blobs, &connect])),
        ("actor", "actor-without-connect", set(&[&connect])),
        (
            "actor",
            "actor-connect-without-files",
            set(&[&blobs, &redis, &later]),
        ),
        (
            "actor",
            "actor-postgres-redis-without-files",
            set(&[&blobs, &later]),
        ),
        (
            "actor",
            "actor-redis-without-files",
            set(&[&blobs, &postgres, &later]),
        ),
        ("actor", "actor-without-redis", set(&[&redis, &later])),
        ("actor", "actor-without-postgres", set(&[&postgres, &later])),
        ("actor", "actor-without-mysql-nats", set(&[&later])),
        ("front", "front-without-files", set(&[&blobs, &connect])),
        ("front", "front-without-connect", set(&[&connect])),
        (
            "front",
            "front-connect-without-files",
            set(&[&blobs, &redis, &later]),
        ),
        (
            "front",
            "front-postgres-redis-without-files",
            set(&[&blobs, &later]),
        ),
        (
            "front",
            "front-redis-without-files",
            set(&[&blobs, &postgres, &later]),
        ),
        ("front", "front-without-redis", set(&[&redis, &later])),
        ("front", "front-without-postgres", set(&[&postgres, &later])),
        ("front", "front-without-mysql-nats", set(&[&later])),
        ("actor-core", "actor-base", set(&[&blobs, &io, &connect])),
        ("front-core", "front-base", set(&[&blobs, &io, &connect])),
    ] {
        gone.insert("wasmkeep:actor/http-stream@0.2.0".into());
        gone.insert("wasmkeep:actor/webhook@0.2.0".into());
        let (imports, exports) = items(&resolve, with);
        let (imports_without, exports_without) = items(&resolve, without);
        let missing: BTreeSet<String> = imports.difference(&imports_without).cloned().collect();
        assert_eq!(missing, gone, "{with} - {without}");
        assert!(
            imports_without.is_subset(&imports),
            "{without} imports more than {with}"
        );
        assert_eq!(
            exports, exports_without,
            "{with} and {without} export the same"
        );
    }
}

/// The languages job compiles these examples. Keep the samples in the guide
/// as complete functions taken from those sources.
#[test]
fn named_step_samples_match_the_examples() {
    let root = repository();
    let guide = std::fs::read_to_string(root.join("docs/build/named-steps.md")).unwrap();
    for (language, file) in [
        ("rust", "order-steps/src/lib.rs"),
        ("python", "py-order-steps/app.py"),
        ("go", "go-order-steps/main.go"),
        ("c", "c-order-steps/order_steps.c"),
        ("zig", "zig-order-steps/order_steps.zig"),
    ] {
        let fence = format!("```{language}\n");
        let (_, rest) = guide.split_once(&fence).unwrap();
        let (sample, _) = rest.split_once("\n```").unwrap();
        let example = std::fs::read_to_string(root.join("examples").join(file)).unwrap();
        assert!(
            sample.contains("order(") && example.contains(sample),
            "sync the {language} sample with {file}"
        );
    }
}
