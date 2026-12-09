# SOLANA_BLOCKCHAIN_ENGINEERING — turpial-pay-risk-report-agent-service

- **Component:** `turpial-pay-risk-report-agent-service`
- **Blockchain Boundary:** Async risk reporting agent loop + PostgreSQL / Kafka event boundary
- **Security Rule:** Never store or expose end-user private keys in off-chain components; enforce human-in-the-loop signing.
