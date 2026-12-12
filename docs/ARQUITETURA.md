
# Arquitetura — Ingestão Sample Mflix

## Visão geral

A solução utiliza uma pipeline parametrizada para extrair documentos do MongoDB Atlas e materializá-los em tabelas Delta Lake na camada Bronze do Databricks.

## Diagrama da arquitetura

```mermaid
flowchart TD
    subgraph SOURCE["Origem"]
        A[(MongoDB Atlas - sample_mflix)]
    end

    subgraph CONFIG["Configuração"]
        B[Pipeline Config - YAML]
        C[Collections - JSON]
        D[Databricks Secrets]
    end

    subgraph INGESTION["Pipeline de Ingestão"]
        E[Extract - PyMongo]
        F[Staging - JSON Lines]
        G[Load - PySpark]
        E --> F --> G
    end

    subgraph STORAGE["Unity Catalog"]
        H[(Delta Lake - Bronze)]
        I[(Control Ingestion Log)]
    end

    subgraph MONITORING["Qualidade e Observabilidade"]
        J[Bronze Job]
        K[Observability]
    end

    A --> E
    B --> E
    C --> E
    D --> E

    G -->|MERGE INSERT| H
    E -.->|Métricas de extração| I
    G -.->|Reconciliação e status| I
    I -->|Última watermark válida| E

    H --> J
    I --> J
    I --> K
```

## Fluxo de ingestão

1. Carregamento das configurações e credenciais.
2. Recuperação da watermark da última carga bem-sucedida.
3. Extração dos documentos do MongoDB utilizando PyMongo.
4. Armazenamento intermediário em JSON Lines.
5. Processamento e validação dos registros com PySpark.
6. Persistência na Bronze utilizando MERGE exclusivamente para inserção.
7. Registro das métricas e do resultado da carga na tabela de controle.
8. Validação da qualidade e disponibilização dos indicadores de observabilidade.

## Organização do Unity Catalog

```text
bronze/
└── sample_mflix/
    ├── staging                  # Volume
    ├── movies                   # Delta
    ├── comments                 # Delta
    ├── users                    # Delta
    ├── theaters                 # Delta
    ├── sessions                 # Delta
    ├── embedded_movies          # Delta
    └── control_ingestion_log    # Delta
```

As tabelas de ingestão são particionadas por `_ingestion_date`.

## Responsabilidades dos componentes

| Componente | Responsabilidade |
|---|---|
| Extract | Extração em lotes, projection e retry |
| Staging | Armazenamento intermediário dos documentos |
| Load | Persistência Delta, deduplicação e reconciliação |
| Control | Auditoria e gerenciamento da watermark |
| Bronze Job | Validação da qualidade dos dados |
| Observability | Monitoramento das execuções |

## Decisões de arquitetura

| Aspecto | Estratégia |
|---|---|
| Formato intermediário | JSON Lines |
| Formato de armazenamento | Delta Lake |
| Schema drift | Canonical Extended JSON e rescue BSON |
| Idempotência | Insert-only MERGE por ID e hash |
| Carga incremental | Watermark persistida pelo campo date |
| Particionamento | _ingestion_date |
| Credenciais | Databricks Secrets |
| Configuração | YAML e JSON externos |

As justificativas técnicas, instruções de execução, resultados e limitações estão disponíveis no [README principal](../README.md).
