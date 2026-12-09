# MICROSERVICE_REQUIREMENTS_INFORMATION — turpial-pay-risk-report-agent-service

- **Service / Module:** `turpial-pay-risk-report-agent-service`
- **Functional Scope:** Autonomous agent service generating and publishing risk reports from domain events and state.
- **Primary Source Footprint:** src/main.rs
- **Persistence & External Boundaries:** Async risk reporting agent loop + PostgreSQL / Kafka event boundary
