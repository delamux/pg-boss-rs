//! The OpenTelemetry messaging conventions pg-boss follows: span names, attribute sets, metric
//! names and the trace context stored on a job. Pure, so it is tested without a tracer.
//!
//! <https://opentelemetry.io/docs/specs/semconv/messaging/>

// Without the `opentelemetry` feature only the carrier helpers are used.
#![cfg_attr(not(feature = "opentelemetry"), allow(dead_code))]

use std::collections::HashMap;

use serde_json::Value;

use crate::domain::JobId;
use crate::domain::QueueCounts;

/// Attribute keys.
pub(crate) mod attr {
    pub(crate) const MESSAGING_SYSTEM: &str = "messaging.system";
    pub(crate) const OPERATION_NAME: &str = "messaging.operation.name";
    pub(crate) const OPERATION_TYPE: &str = "messaging.operation.type";
    pub(crate) const DESTINATION_NAME: &str = "messaging.destination.name";
    pub(crate) const MESSAGE_ID: &str = "messaging.message.id";
    pub(crate) const BATCH_MESSAGE_COUNT: &str = "messaging.batch.message_count";
    pub(crate) const ERROR_TYPE: &str = "error.type";
    pub(crate) const DB_NAMESPACE: &str = "db.namespace";
    pub(crate) const SCHEMA: &str = "pgboss.schema";
    pub(crate) const RETRY_COUNT: &str = "pgboss.job.retry_count";
    pub(crate) const JOB_STATE: &str = "pgboss.job.state";
}

/// Metric names.
pub(crate) mod metric {
    pub(crate) const OPERATION_DURATION: &str = "messaging.client.operation.duration";
    pub(crate) const SENT_MESSAGES: &str = "messaging.client.sent.messages";
    pub(crate) const CONSUMED_MESSAGES: &str = "messaging.client.consumed.messages";
    pub(crate) const PROCESS_DURATION: &str = "messaging.process.duration";
    pub(crate) const QUEUE_JOBS: &str = "pgboss.queue.jobs";
}

/// The `messaging.system` value.
pub(crate) const MESSAGING_SYSTEM: &str = "pg-boss";
/// The instrumentation scope spans and instruments are created under.
pub(crate) const INSTRUMENTATION_SCOPE: &str = "pg-boss";
/// The `error.type` of a failure with no type worth naming, such as a handler's error.
pub(crate) const OTHER_ERROR: &str = "_OTHER";
/// The key a job payload carries its trace context under.
pub(crate) const PAYLOAD_TRACE_CONTEXT: &str = "traceContext";
/// The bucket boundaries the messaging conventions recommend for their duration histograms.
pub(crate) const DURATION_BUCKETS: [f64; 14] = [
    0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0,
];

/// The trace context a send stores on its jobs, as the propagator wrote it.
pub(crate) type TraceCarrier = HashMap<String, String>;

/// The four kinds of messaging operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OperationType {
    Send,
    Receive,
    Process,
    Settle,
}

impl OperationType {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Send => "send",
            Self::Receive => "receive",
            Self::Process => "process",
            Self::Settle => "settle",
        }
    }
}

/// An operation pg-boss traces.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Operation {
    Send,
    Insert,
    Upsert,
    Flow,
    Publish,
    Receive,
    Process,
    Complete,
    Fail,
    Cancel,
    Delete,
}

impl Operation {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Send => "send",
            Self::Insert => "insert",
            Self::Upsert => "upsert",
            Self::Flow => "flow",
            Self::Publish => "publish",
            Self::Receive => "receive",
            Self::Process => "process",
            Self::Complete => "complete",
            Self::Fail => "fail",
            Self::Cancel => "cancel",
            Self::Delete => "delete",
        }
    }

    pub(crate) const fn kind(self) -> OperationType {
        match self {
            Self::Send | Self::Insert | Self::Upsert | Self::Flow | Self::Publish => {
                OperationType::Send
            }
            Self::Receive => OperationType::Receive,
            Self::Process => OperationType::Process,
            Self::Complete | Self::Fail | Self::Cancel | Self::Delete => OperationType::Settle,
        }
    }
}

/// `{operation} {destination}`, or the operation alone when there is no single destination.
pub(crate) fn span_name(operation: Operation, destination: Option<&str>) -> String {
    match destination {
        Some(destination) => format!("{} {destination}", operation.as_str()),
        None => operation.as_str().to_string(),
    }
}

/// An attribute value.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum AttributeValue {
    Text(String),
    Int(i64),
}

impl From<&str> for AttributeValue {
    fn from(value: &str) -> Self {
        Self::Text(value.to_string())
    }
}

impl From<String> for AttributeValue {
    fn from(value: String) -> Self {
        Self::Text(value)
    }
}

impl From<usize> for AttributeValue {
    fn from(value: usize) -> Self {
        Self::Int(i64::try_from(value).unwrap_or(i64::MAX))
    }
}

impl From<u32> for AttributeValue {
    fn from(value: u32) -> Self {
        Self::Int(i64::from(value))
    }
}

/// Attributes in the order they were set.
pub(crate) type Attributes = Vec<(&'static str, AttributeValue)>;

/// Where pg-boss lives: its schema, and once known, its database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Namespace {
    schema: String,
    database: Option<String>,
}

impl Namespace {
    pub(crate) fn new(schema: impl Into<String>) -> Self {
        Self {
            schema: schema.into(),
            database: None,
        }
    }

    /// The same namespace in `database`.
    pub(crate) fn in_database(self, database: impl Into<String>) -> Self {
        Self {
            database: Some(database.into()),
            ..self
        }
    }

    /// `db.namespace` follows the PostgreSQL convention, `{database}|{schema}`, so the same
    /// schema in two databases stays apart; it is left out until the database is known.
    pub(crate) fn attributes(&self) -> Attributes {
        self.database
            .as_ref()
            .map(|database| {
                (
                    attr::DB_NAMESPACE,
                    AttributeValue::Text(format!("{database}|{}", self.schema)),
                )
            })
            .into_iter()
            .chain([(
                attr::SCHEMA,
                AttributeValue::from(self.schema.as_str()),
            )])
            .collect()
    }
}

/// The attributes every span and metric of `operation` carries.
pub(crate) fn base_attributes(
    namespace: &Namespace,
    operation: Operation,
    destination: Option<&str>,
) -> Attributes {
    let mut attributes: Attributes = vec![
        (
            attr::MESSAGING_SYSTEM,
            MESSAGING_SYSTEM.into(),
        ),
        (
            attr::OPERATION_NAME,
            operation.as_str().into(),
        ),
        (
            attr::OPERATION_TYPE,
            operation.kind().as_str().into(),
        ),
    ];
    attributes.extend(namespace.attributes());
    attributes.extend(destination.map(|name| (attr::DESTINATION_NAME, name.into())));
    attributes
}

/// The message id of a single message, or the size of a batch.
pub(crate) fn message_attributes(ids: &[JobId]) -> Attributes {
    match ids {
        [id] => vec![(attr::MESSAGE_ID, id.to_string().into())],
        _ => vec![(
            attr::BATCH_MESSAGE_COUNT,
            ids.len().into(),
        )],
    }
}

/// A span's attributes as a metric records them: without the per-message ones, which would give
/// each message its own series, and with `error.type` when the operation failed.
pub(crate) fn metric_attributes(attributes: &Attributes, error_type: Option<&str>) -> Attributes {
    const PER_MESSAGE: [&str; 3] = [
        attr::MESSAGE_ID,
        attr::BATCH_MESSAGE_COUNT,
        attr::RETRY_COUNT,
    ];
    attributes
        .iter()
        .filter(|(key, _)| !PER_MESSAGE.contains(key))
        .cloned()
        .chain(error_type.map(|kind| (attr::ERROR_TYPE, kind.into())))
        .collect()
}

/// The low-cardinality name of an error: its variant, such as `Database` or `QueueNotFound`.
pub(crate) fn error_type(error: &crate::Error) -> String {
    let debug = format!("{error:?}");
    debug
        .split(|c: char| !c.is_alphanumeric() && c != '_')
        .next()
        .filter(|name| !name.is_empty())
        .map_or_else(
            || OTHER_ERROR.to_string(),
            str::to_string,
        )
}

/// The carrier as the jsonb column stores it; `None` when the propagator wrote nothing.
pub(crate) fn carrier_to_json(carrier: &TraceCarrier) -> Option<Value> {
    (!carrier.is_empty()).then(|| {
        Value::Object(
            carrier
                .iter()
                .map(|(key, value)| {
                    (
                        key.clone(),
                        Value::String(value.clone()),
                    )
                })
                .collect(),
        )
    })
}

/// The carrier a job stored: an object of strings, or that object encoded as a JSON string.
/// `None` for anything else or an empty carrier.
pub(crate) fn carrier_from_json(value: &Value) -> Option<TraceCarrier> {
    let object = match value {
        Value::String(text) => serde_json::from_str::<Value>(text).ok()?,
        other => other.clone(),
    };
    let carrier: TraceCarrier = object
        .as_object()?
        .iter()
        .filter_map(|(key, value)| value.as_str().map(|text| (key.clone(), text.to_string())))
        .collect();
    (!carrier.is_empty()).then_some(carrier)
}

/// Stores `carrier` on every job of an insert payload; leaves the payload alone without one.
pub(crate) fn attach_carrier(payload: &mut Value, carrier: Option<&Value>) {
    let Some(carrier) = carrier else {
        return;
    };
    let jobs: Vec<&mut Value> = match payload {
        Value::Array(jobs) => jobs.iter_mut().collect(),
        job => vec![job],
    };
    jobs.into_iter()
        .filter_map(Value::as_object_mut)
        .for_each(|job| {
            job.insert(
                PAYLOAD_TRACE_CONTEXT.to_string(),
                carrier.clone(),
            );
        });
}

/// A queue's jobs by state, as `pgboss.queue.jobs` reports them.
pub(crate) fn queue_job_states(counts: &QueueCounts) -> [(&'static str, u64); 5] {
    [
        ("deferred", u64::from(counts.deferred)),
        ("ready", u64::from(counts.ready)),
        ("blocked", u64::from(counts.blocked)),
        ("active", u64::from(counts.active)),
        ("failed", u64::from(counts.failed)),
    ]
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn value<'a>(attributes: &'a Attributes, key: &str) -> Option<&'a AttributeValue> {
        attributes
            .iter()
            .find(|(name, _)| *name == key)
            .map(|(_, value)| value)
    }

    #[test]
    fn span_names_carry_their_destination_when_there_is_one() {
        assert_eq!(
            span_name(Operation::Send, Some("emails")),
            "send emails"
        );
        assert_eq!(span_name(Operation::Send, None), "send");
        assert_eq!(
            span_name(Operation::Delete, Some("q")),
            "delete q"
        );
    }

    #[test]
    fn operations_map_to_their_messaging_type() {
        assert_eq!(
            Operation::Upsert.kind(),
            OperationType::Send
        );
        assert_eq!(
            Operation::Receive.kind(),
            OperationType::Receive
        );
        assert_eq!(
            Operation::Process.kind(),
            OperationType::Process
        );
        assert_eq!(
            Operation::Cancel.kind(),
            OperationType::Settle
        );
    }

    #[test]
    fn the_namespace_names_its_database_once_known() {
        let namespace = Namespace::new("pgboss");
        assert_eq!(
            value(
                &namespace.attributes(),
                attr::DB_NAMESPACE
            ),
            None
        );
        let known = namespace.in_database("app");
        assert_eq!(
            value(&known.attributes(), attr::DB_NAMESPACE),
            Some(&AttributeValue::Text(
                "app|pgboss".into()
            ))
        );
        assert_eq!(
            value(&known.attributes(), attr::SCHEMA),
            Some(&AttributeValue::Text("pgboss".into()))
        );
    }

    #[test]
    fn base_attributes_describe_the_operation() {
        let attributes = base_attributes(
            &Namespace::new("s"),
            Operation::Complete,
            Some("q"),
        );
        assert_eq!(
            value(&attributes, attr::MESSAGING_SYSTEM),
            Some(&AttributeValue::Text("pg-boss".into()))
        );
        assert_eq!(
            value(&attributes, attr::OPERATION_TYPE),
            Some(&AttributeValue::Text("settle".into()))
        );
        assert_eq!(
            value(&attributes, attr::DESTINATION_NAME),
            Some(&AttributeValue::Text("q".into()))
        );
        let anonymous = base_attributes(
            &Namespace::new("s"),
            Operation::Send,
            None,
        );
        assert_eq!(
            value(&anonymous, attr::DESTINATION_NAME),
            None
        );
    }

    #[test]
    fn one_message_is_named_and_a_batch_is_counted() {
        let id = JobId::random();
        assert_eq!(
            message_attributes(&[id]),
            vec![(
                attr::MESSAGE_ID,
                AttributeValue::Text(id.to_string())
            )]
        );
        assert_eq!(
            message_attributes(&[id, id]),
            vec![(
                attr::BATCH_MESSAGE_COUNT,
                AttributeValue::Int(2)
            )]
        );
    }

    #[test]
    fn metrics_drop_per_message_attributes_and_add_the_error_type() {
        let mut attributes = base_attributes(
            &Namespace::new("s"),
            Operation::Process,
            Some("q"),
        );
        attributes.push((attr::MESSAGE_ID, "id".into()));
        attributes.push((attr::RETRY_COUNT, 2u32.into()));
        let metric = metric_attributes(&attributes, Some("Database"));
        assert_eq!(value(&metric, attr::MESSAGE_ID), None);
        assert_eq!(value(&metric, attr::RETRY_COUNT), None);
        assert_eq!(
            value(&metric, attr::ERROR_TYPE),
            Some(&AttributeValue::Text("Database".into()))
        );
        assert_eq!(
            value(
                &metric_attributes(&attributes, None),
                attr::ERROR_TYPE
            ),
            None
        );
    }

    #[test]
    fn errors_are_named_by_their_variant() {
        assert_eq!(
            error_type(&crate::Error::QueueNotFound("q".into())),
            "QueueNotFound"
        );
        assert_eq!(
            error_type(&crate::Error::MissingConnection),
            "MissingConnection"
        );
    }

    #[test]
    fn a_carrier_round_trips_through_the_column() {
        let carrier = TraceCarrier::from([(
            "traceparent".to_string(),
            "00-ab-cd-01".to_string(),
        )]);
        let stored = carrier_to_json(&carrier).unwrap();
        assert_eq!(
            stored,
            json!({"traceparent": "00-ab-cd-01"})
        );
        assert_eq!(
            carrier_from_json(&stored),
            Some(carrier.clone())
        );
        assert_eq!(
            carrier_from_json(&Value::String(stored.to_string())),
            Some(carrier)
        );
        assert_eq!(
            carrier_to_json(&TraceCarrier::new()),
            None
        );
        assert_eq!(carrier_from_json(&json!({})), None);
        assert_eq!(carrier_from_json(&json!(3)), None);
    }

    #[test]
    fn a_carrier_is_attached_to_every_job_of_a_payload() {
        let mut payload = json!([{"data": 1}, {"data": 2}]);
        attach_carrier(
            &mut payload,
            Some(&json!({"traceparent": "x"})),
        );
        assert_eq!(
            payload[0][PAYLOAD_TRACE_CONTEXT],
            json!({"traceparent": "x"})
        );
        assert_eq!(
            payload[1][PAYLOAD_TRACE_CONTEXT],
            json!({"traceparent": "x"})
        );
        let mut untouched = json!([{"data": 1}]);
        attach_carrier(&mut untouched, None);
        assert_eq!(untouched, json!([{"data": 1}]));
    }

    #[test]
    fn queue_jobs_are_reported_by_state() {
        let counts = QueueCounts {
            deferred: 1,
            blocked: 2,
            queued: 9,
            ready: 3,
            active: 4,
            failed: 5,
            total: 20,
        };
        assert_eq!(
            queue_job_states(&counts),
            [
                ("deferred", 1),
                ("ready", 3),
                ("blocked", 2),
                ("active", 4),
                ("failed", 5)
            ]
        );
    }
}
