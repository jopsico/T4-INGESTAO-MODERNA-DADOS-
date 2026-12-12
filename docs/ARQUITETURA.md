# Arquitetura

```mermaid
flowchart TD
  A[MongoDB Atlas: seis coleções] --> B[Extract: cursor, projection, retry]
  C[Config YAML + JSON] --> B
  D[Databricks Secrets] --> B
  B --> E[Volume UC: JSONL por execução]
  E --> F[PySpark: schema envelope, qualidade]
  F --> G[Delta Bronze: insert-only MERGE]
  G --> H[Control ingestion log]
  H -->|Última watermark SUCCESS| B
  G --> I[Task de validação]
  H --> J[Consultas de observabilidade]
```
