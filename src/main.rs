use chrono::Utc;
use rdkafka::{
    config::ClientConfig,
    consumer::{CommitMode, Consumer, StreamConsumer},
    message::{Header, Headers, OwnedHeaders},
    producer::{FutureProducer, FutureRecord},
    Message,
};
use serde_json::{json, Value};
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::time::Duration;
use tracing::{error, info, warn};
use uuid::Uuid;

struct ReportAgentConfig {
    database_url: String,
    kafka_brokers: String,
    in_topic: String,
    allow_topic: String,
    review_topic: String,
    risk_score_threshold: f64,
    model_id: String,
}

impl ReportAgentConfig {
    fn from_env() -> Self {
        let win_host = std::env::var("WIN_HOST").unwrap_or_else(|_| "172.25.208.1".to_string());
        Self {
            database_url: std::env::var("DATABASE_URL").unwrap_or_else(|_| {
                format!(
                    "postgres://postgres:Enginer012%25@{}:5432/turpial_pay_risk_report",
                    win_host
                )
            }),
            kafka_brokers: std::env::var("KAFKA_BROKERS")
                .unwrap_or_else(|_| format!("{}:9094", win_host)),
            in_topic: "turpial.payments.risk.evaluated".to_string(),
            allow_topic: "turpial.payments.risk.transaction_allowed".to_string(),
            review_topic: "turpial.payments.risk.human_review_required".to_string(),
            risk_score_threshold: std::env::var("RISK_SCORE_THRESHOLD")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0.65),
            model_id: "turpial-report-reviewer-v1".to_string(),
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .json()
        .init();

    let config = ReportAgentConfig::from_env();
    let pool: PgPool = PgPoolOptions::new()
        .max_connections(10)
        .connect(&config.database_url)
        .await?;

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &config.kafka_brokers)
        .set("message.timeout.ms", "5000")
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .create()?;

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &config.kafka_brokers)
        .set("group.id", "turpial-risk-report-agent-group")
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .create()?;

    consumer.subscribe(&[&config.in_topic])?;
    info!(in_topic = %config.in_topic, "turpial-pay-risk-report-agent-service listening");

    loop {
        match consumer.recv().await {
            Err(e) => warn!(error = %e, "Kafka consumer error in report agent"),
            Ok(msg) => {
                if let Some(raw) = msg.payload() {
                    if let Ok(payload) = serde_json::from_slice::<Value>(raw) {
                        let source_event_id = payload["event_id"]
                            .as_str()
                            .and_then(|s| Uuid::parse_str(s).ok())
                            .unwrap_or_else(Uuid::new_v4);
                        let aggregate_id = payload["aggregate_id"]
                            .as_str()
                            .and_then(|s| Uuid::parse_str(s).ok())
                            .unwrap_or_else(Uuid::new_v4);
                        let correlation_id = payload["correlation_id"]
                            .as_str()
                            .and_then(|s| Uuid::parse_str(s).ok())
                            .unwrap_or_else(Uuid::new_v4);

                        let wallet = payload["actor_wallet_pubkey"].as_str().unwrap_or("");
                        let amount_lamports = payload["amount_lamports"].as_i64().unwrap_or(0);
                        let risk_score = payload["risk_score"].as_f64().unwrap_or(0.0);
                        let risk_decision = payload["decision"].as_str().unwrap_or("APPROVED");
                        let reason = payload["reason"].as_str().unwrap_or("Sin detalle");
                        let upstream_confidence = payload["confidence_score"].as_f64().unwrap_or(0.85);

                        let has_risk = risk_decision.eq_ignore_ascii_case("REJECTED")
                            || risk_score >= config.risk_score_threshold;

                        let (action_taken, review_status, out_topic, event_type, report_title, report_body, confidence_score) =
                            if has_risk {
                                let title = format!("Informe de Riesgo para Revisión Humana — {}", aggregate_id);
                                let body = format!(
                                    "Transacción retenida para revisión humana. Wallet: {} | Monto (lamports): {} | risk_score: {:.4} | Motivo: {}",
                                    wallet, amount_lamports, risk_score, reason
                                );
                                let conf = (upstream_confidence * 0.96).clamp(0.50, 0.99);
                                (
                                    "SENT_TO_HUMAN_REVIEW",
                                    "QUARANTINED_PENDING_HUMAN_REVIEW",
                                    &config.review_topic,
                                    "PaymentRiskHumanReviewRequired",
                                    title,
                                    body,
                                    conf,
                                )
                            } else {
                                let title = format!("Autorización de Transacción Sin Riesgo — {}", aggregate_id);
                                let body = format!(
                                    "Evaluación sin riesgo relevante; se permite continuar la transacción. Wallet: {} | Monto (lamports): {} | risk_score: {:.4} | Motivo: {}",
                                    wallet, amount_lamports, risk_score, reason
                                );
                                let conf = (upstream_confidence * 0.98).clamp(0.50, 0.99);
                                (
                                    "ALLOW_TRANSACTION",
                                    "APPROVED_FOR_EXECUTION",
                                    &config.allow_topic,
                                    "PaymentTransactionAllowed",
                                    title,
                                    body,
                                    conf,
                                )
                            };

                        let report_id = Uuid::new_v4();
                        let db_res = sqlx::query(
                            r#"
                            INSERT INTO risk_review_reports (
                                id, source_event_id, aggregate_id, correlation_id,
                                actor_wallet_pubkey, amount_lamports, risk_score,
                                risk_decision, action_taken, review_status,
                                input_payload, report_title, report_body,
                                kafka_topic_emitted, model_id, engine, confidence_score
                            )
                            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
                            "#,
                        )
                        .bind(report_id)
                        .bind(source_event_id)
                        .bind(aggregate_id)
                        .bind(correlation_id)
                        .bind(wallet)
                        .bind(amount_lamports)
                        .bind(risk_score)
                        .bind(risk_decision)
                        .bind(action_taken)
                        .bind(review_status)
                        .bind(&payload)
                        .bind(&report_title)
                        .bind(&report_body)
                        .bind(out_topic)
                        .bind(&config.model_id)
                        .bind("report-reviewer-agent")
                        .bind(confidence_score)
                        .execute(&pool)
                        .await;

                        if let Err(e) = db_res {
                            error!(error = %e, "Failed to persist risk review report");
                            continue;
                        }

                        let out_payload = json!({
                            "event_id": Uuid::new_v4(),
                            "event_type": event_type,
                            "report_id": report_id,
                            "aggregate_id": aggregate_id,
                            "correlation_id": correlation_id,
                            "causation_id": source_event_id,
                            "actor_wallet_pubkey": wallet,
                            "amount_lamports": amount_lamports,
                            "risk_score": risk_score,
                            "risk_decision": risk_decision,
                            "action_taken": action_taken,
                            "review_status": review_status,
                            "confidence_score": confidence_score,
                            "report_title": report_title,
                            "report_body": report_body,
                            "emitted_at": Utc::now()
                        });

                        let traceparent = msg
                            .headers()
                            .and_then(|h| {
                                (0..h.count()).find_map(|i| {
                                    let hdr = h.get(i);
                                    if hdr.key == "traceparent" {
                                        hdr.value.and_then(|v| std::str::from_utf8(v).ok())
                                    } else {
                                        None
                                    }
                                })
                            })
                            .unwrap_or("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
                            .to_string();

                        let headers = OwnedHeaders::new()
                            .insert(Header { key: "event_type", value: Some(event_type) })
                            .insert(Header { key: "action_taken", value: Some(action_taken) })
                            .insert(Header { key: "correlation_id", value: Some(correlation_id.to_string().as_str()) })
                            .insert(Header { key: "causation_id", value: Some(source_event_id.to_string().as_str()) })
                            .insert(Header { key: "traceparent", value: Some(&traceparent) });

                        let key = aggregate_id.to_string();
                        let body_str = out_payload.to_string();
                        if producer
                            .send(
                                FutureRecord::to(out_topic).key(&key).payload(&body_str).headers(headers),
                                Duration::from_secs(5),
                            )
                            .await
                            .is_ok()
                        {
                            info!(
                                aggregate_id = %aggregate_id,
                                action = action_taken,
                                status = review_status,
                                confidence = confidence_score,
                                topic = %out_topic,
                                "Risk review report persisted and published to Kafka"
                            );
                        }
                    }
                }
                let _ = consumer.commit_message(&msg, CommitMode::Async);
            }
        }
    }
}
