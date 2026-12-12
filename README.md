
# Ingestão Moderna de Dados — Sample Mflix

Projeto acadêmico da disciplina de Engenharia de Dados — Ingestão Moderna de Dados.

Pipeline genérica e parametrizada para ingestão de dados do MongoDB Atlas na camada Bronze de um Data Lake, utilizando Databricks, PySpark e Delta Lake.

## Tecnologias

- Python
- PyMongo
- PySpark
- MongoDB Atlas
- Delta Lake
- Databricks
- Unity Catalog
- Git e GitHub

## Arquitetura

```mermaid
flowchart TD
    A[MongoDB Atlas] --> B[Extração com PyMongo]
    C[Configuração YAML e JSON] --> B
    D[Databricks Secrets] --> B
    B --> E[Staging - Unity Catalog Volume]
    E --> F[Processamento PySpark]
    F --> G[Bronze - Delta Lake]
    G --> H[Control Ingestion Log]
    H -->|Watermark| B
    G --> I[Validação de qualidade]
    H --> J[Observabilidade]
```

A extração é realizada em lotes, com armazenamento intermediário em JSON Lines. Os documentos são persistidos em tabelas Delta, preservando sua estrutura original após as projeções configuradas e adicionando metadados de rastreabilidade.

## Estrutura do projeto

```text
config/
    pipeline_config.yaml
    collections.json

jobs/
    ingestion_job.py
    bronze_job.py

notebooks/
    setup_secrets.py
    setup_catalog.py
    check_incremental.py
    observability.sql

src/
    __init__.py
    configuration.py
    control.py
    core.py
    extract.py
    load.py
    pipeline.py

tests/
    test_core.py

docs/
    ARQUITETURA.md
    evidencias/

CONTRIBUICOES.md
README.md
```

Os arquivos e exemplos originais do professor foram preservados no repositório.

## Estratégias de ingestão

| Coleção | Modo de carga | Watermark |
|---|---|---|
| movies | Full | — |
| comments | Incremental | date |
| users | Full | — |
| theaters | Full | — |
| sessions | Full | — |
| embedded_movies | Full | — |

Todas as coleções são processadas pelo mesmo componente de ingestão. Os parâmetros são definidos externamente nos arquivos de configuração.

Na primeira execução, a coleção `comments` é carregada integralmente devido à ausência de uma watermark anterior.

## Decisões técnicas

### Uso eficiente de recursos

- Leitura em lotes de 500 documentos.
- Projection para evitar a transferência de campos desnecessários.
- Reutilização da conexão com o MongoDB.
- Retry com backoff para falhas transitórias.
- Controle do paralelismo por coleção.
- Extração progressiva para o staging, sem acumular coleções completas na memória.

### Idempotência

A persistência utiliza MERGE exclusivamente para inserção, considerando a combinação de `_source_id` e `_record_hash`.

Documentos idênticos não são inseridos novamente. Alterações no conteúdo geram novas versões, preservando os estados distintos na Bronze.

### Carga incremental

A coleção `comments` utiliza o campo `date` como watermark.

A última watermark bem-sucedida é recuperada da tabela de controle. São extraídos apenas documentos com data superior à watermark anterior.

### Schema drift

Os documentos são armazenados em Canonical Extended JSON, permitindo preservar estruturas aninhadas, arrays e diferenças de tipos entre documentos.

Registros com problemas de serialização possuem tratamento de rescue em BSON, quando possível.

### Segurança

As credenciais são recuperadas por meio do Databricks Secrets.

As projeções excluem `users.password` e `sessions.jwt` por segurança, além de `embedded_movies.plot_embedding` para reduzir o volume transferido.

Essas exclusões são intencionais e documentadas.

## Rastreabilidade e qualidade

Todas as tabelas Bronze possuem as seguintes colunas de controle:

| Coluna | Finalidade |
|---|---|
| _source_id | Identificador original |
| _record_hash | Identificação do conteúdo |
| _ingestion_id | UUID da execução |
| _ingestion_timestamp | Timestamp de ingestão em UTC |
| _source_path | Identificação da origem |
| _load_type | Tipo de carga |
| _ingestion_date | Data de ingestão e particionamento |

A tabela `bronze.sample_mflix.control_ingestion_log` registra as métricas, watermarks, duração, status e erros de cada carga.

As validações verificam contagens, chaves nulas, duplicidades e reconciliação dos registros, utilizando tolerância zero para as divergências definidas na pipeline.

## Como executar

### 1. Preparação

Conecte o repositório ao Databricks utilizando um Git Folder.

Execute os notebooks:

- `notebooks/setup_secrets`
- `notebooks/setup_catalog`

### 2. Ingestão

Abra `jobs/ingestion_job` e configure os widgets:

| Parâmetro | Valor |
|---|---|
| project_root | Caminho absoluto do projeto no Workspace |
| config_file | collections.json |
| collection | all ou nome da coleção |

Execute as células em ordem e guarde o `ingestion_id` retornado.

### 3. Validação

Execute `jobs/bronze_job` com os mesmos parâmetros da ingestão e o respectivo `ingestion_id`.

### 4. Observabilidade

Execute `notebooks/observability` para consultar os indicadores gerais, desempenho por coleção, monitoramento diário e histórico de auditoria.

O notebook `check_incremental` permite verificar a existência de novos comentários na origem sem modificar o MongoDB.

## Resultados

As três execuções foram realizadas no Databricks em 12/12/2026.

### Execução 01 — Carga inicial

| Coleção | Registros lidos | Registros gravados |
|---|---:|---:|
| movies | 23539 | 23539 |
| comments | 50320 | 50320 |
| users | 185 | 185 |
| theaters | 1564 | 1564 |
| sessions | 1 | 1 |
| embedded_movies | 1500 | 1500 |
| Total | 77109 | 77109 |

### Validação da carga incremental

| Indicador | Execução 01 | Execução 02 | Execução 03 |
|---|---:|---:|---:|
| Comentários lidos | 50320 | 0 | 2 |
| Comentários gravados | 50320 | 0 | 2 |
| Total acumulado | 50320 | 50320 | 50322 |
| Status | SUCCESS | SUCCESS | SUCCESS |

### Evolução da watermark

- Execução 01: 2026-08-31T05:45:50.889+00:00
- Execução 02: 2026-08-31T05:45:50.889+00:00
- Execução 03: 2026-12-12T13:19:13.704+00:00

A terceira execução utilizou dois novos comentários identificados no banco compartilhado da disciplina. Não foram realizadas inserções manuais pelo grupo, evitando alterações não autorizadas na origem.

### Resultado consolidado

- 77.111 documentos inseridos.
- 6 coleções processadas.
- 3 execuções de ingestão.
- 8 registros de auditoria.
- 100% de sucesso nas cargas registradas.
- 50.322 comentários com identificadores distintos.
- Nenhum comentário duplicado no cenário validado.

As evidências estão disponíveis em [docs/evidencias](docs/evidencias/).

## Testes automatizados

Os testes verificam a geração de hashes, a lógica da watermark e a parametrização da pipeline.

```bash
python -m pip install pyyaml
python -m unittest discover -s tests -v
```

## Limitações conhecidas

- Documentos atrasados com data igual ou anterior à watermark não são capturados automaticamente.
- Alterações e exclusões na origem não são integralmente capturadas como em uma solução CDC.
- A deduplicação preserva conteúdos distintos, não todos os eventos de alteração.
- A extração com PyMongo ocorre no driver, sendo adequada ao volume acadêmico utilizado.
- As projeções configuradas impedem que a Bronze seja considerada um backup integral da origem.
- A gravação dos dados e do log ocorre em transações distintas.
- A pipeline deve ser executada sem concorrência.
- Os arquivos de staging exigem uma política de retenção.

## Documentação

- [Arquitetura da solução](docs/ARQUITETURA.md)
- [Evidências de execução](docs/evidencias/)
- [Contribuições individuais](CONTRIBUICOES.md)

## Referência

[Repositório original da disciplina](https://github.com/leivio/T4-INGESTAO-MODERNA-DADOS-)
