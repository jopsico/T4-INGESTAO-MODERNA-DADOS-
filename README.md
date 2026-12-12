# Ingestão moderna — sample_mflix

Projeto acadêmico para Databricks + MongoDB Atlas. Implementação de referência não executada em um workspace real. Evidências e contribuições devem ser preenchidas pelos integrantes.

## Executar
1. Extraia o ZIP, faça fork do repositório docente, crie uma branch e adicione os arquivos na raiz do fork; conecte-o em Workspace > Create > Git folder. Abra PR do fork para o repositório original ao concluir. Preserve os arquivos docentes existentes.
2. Execute `notebooks/00_secrets` separadamente. Reutilize o Secret autorizado da aula; não comite URI. A criação interativa opcional está no próprio notebook (SDK + getpass, sujeita às permissões e suporte do compute), com alternativa CLI. O `01_setup` prepara catálogo, schema e volume; se não tiver permissões, ajuste o JSON e o setup para um catálogo autorizado.
3. Copie o caminho absoluto da raiz do Git folder, começando por `/Workspace/`, para o widget `project_root` em `jobs/ingestion_job`. Use `collections.json`. Execute as células em ordem. O notebook instala PyMongo e PyYAML e reinicia Python; na task de validação configure PyYAML como dependência do ambiente, se necessário. Serverless depende de acesso de rede ao Atlas e permissões UC. Nunca abra a rede indiscriminadamente.
4. Execute `jobs/bronze_job` com o mesmo `project_root` e `ingestion_id` impresso. Para o Job, use duas tasks, `ingestao_bronze` (`jobs/ingestion_job`) e `validacao_qualidade` (`jobs/bronze_job`), dependência All succeeded. Parâmetro `ingestion_id` da segunda: `{{tasks.ingestao_bronze.values.ingestion_id}}`. Defina também `project_root`, `config_file` e `collection` (all ou comments) nas duas tasks. Max concurrent runs = 1, retry 1 se disponível, notificação de falha e cron `0 0 * * * ?`, timezone America/Sao_Paulo. Pause quando não precisar.
5. Execute `04_observabilidade` e registre resultados, seguindo `docs/evidencias.md`. Há também `05_demo_privada` + `demo.json` para reproduzir três cargas em MongoDB próprio/autorizado, nunca no compartilhado. Use as consultas para criar visualizações em dashboard, caso deseje o bônus.
6. Testes locais: `python -m pip install pyyaml` e `python -m unittest discover -s tests -v`. Não precisam de PySpark nem MongoDB. Para teste no Databricks, validar ambas as tasks e os três cenários reais. Não há garantia de que código não testado em cluster funcionará sem ajustes.

## Arquitetura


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

## R1–R8 e decisões
- R1: `src/extract.py`, `src/load.py`, `src/control.py`, `src/pipeline.py` separados; config YAML + JSON declaram banco, coleção, modo, watermark, destino, projection, partições. Um único laço genérico.
- R2: cursor com batch_size 500, JSONL streaming sem list(cursor), projection de exclusão, conexão reutilizada/pool limitado, retry de falhas transitórias da extração com backoff, repartition(1–2) e um MERGE por coleção. `.first()` lê apenas uma linha de agregação/metadata. O driver ainda é gargalo e o arquivo staging cresce em disco. Repartition orienta o paralelismo, não garante número físico de arquivos Delta.
- R3: comments incremental por BSON Date, demais full; watermark UTC com precisão de milissegundos, max dos logs SUCCESS por fonte/destino. Filtro estrito $gt após a watermark persistida. Na primeira execução sem watermark consulta tudo. Campos ausentes ou de tipo divergente são preservados e sinalizados na carga inicial; o filtro incremental por data não captura novos documentos com watermark ausente/inválida. Insert-only MERGE por _source_id + _record_hash ignora o mesmo conteúdo; alteração gera nova versão, nunca sobrescreve. Não captura retorno ao conteúdo anterior como evento novo nem deletes. Limitação: atualizações de comments sem alterar date ou eventos atrasados ou empatados na watermark podem não ser capturados; reconciliar full periodicamente ou migrar para CDC. A carga de movies full tem custo de leitura maior, aceitável para o dataset da aula. Uma execução por vez é obrigatória (incluindo manuais); concorrência não é protegida por constraint de unicidade Delta.
- R4: _ingestion_id (UUID do run, compartilhado entre coleções), _ingestion_timestamp (UTC da transação de ingestão), _source_path, _load_type, _ingestion_date e _source_id. Duplicatas ignoradas são auditadas no log, não recebem outro registro de linhagem no destino.
- R5: bronze.sample_mflix.control_ingestion_log, uma linha por coleção/run; registra contagens e watermark. Commit de dados e log são transações distintas: em falha de log após commit, rerun deduplica, mas a auditoria daquela tentativa pode faltar. Falhas de infraestrutura anteriores à criação do log/obtenção do Secret e término abrupto do processo podem impedir logging. Em produção, controle de execução STARTED e reconciliador externo seriam recomendados. Mensagem de erro sanitizada (tipo ou mensagem de qualidade), sem URI.
- R6: Delta gerenciada, particionada por _ingestion_date. Append-only lógico via MERGE INSERT, sem UPDATE/DELETE/overwrite. Projeções autorizadas pela documentação docente: users.password e sessions.jwt (segurança), embedded_movies.plot_embedding (memória). Não renomeia campos de negócio; body guarda documento projetado. Não representa um backup integral das três coleções com exclusões.
- R7: Canonical Extended JSON preserva tipos BSON e estruturas heterogêneas; envelope com schema fixo, não precisa mergeSchema para drift de negócio. Hash normaliza ordem de chaves, preserva ordem de arrays. Em erro de serialização, rescue BSON em base64 quando possível; se também falhar, execução falha sem descartar silenciosamente. Watermark inválida sinalizada em _quarantine_reason. A Silver deverá interpretar o Extended JSON (incluindo wrappers BSON), tipar e validar campos. Não é CDC nem normalização de negócio.
- R8: limiar zero para chaves nulas/duplicadas no lote, diferença entre count_documents(query), extraídos e staging, ou registros do lote não localizados no destino. A reconciliação compara lidos = novos + já existentes; registra versões acumuladas e IDs distintos. Se IDs distintos do destino forem menores que o count total da origem, falha/PARTIAL; excedentes são aceitáveis por histórico/deleções e não provam cobertura de IDs individuais. Contagens de origem não são snapshot consistente: mudanças durante extração podem causar falsos alertas. Watermark não avança em falha. Coleção existente vazia é válida. Nenhum lote com chave inválida é persistido na Bronze; staging permanece para investigação. Staging (incluindo tentativas interrompidas) exige política de retenção e ACL adequadas; não é apagado automaticamente nesta versão.

## Bônus planejados
Orquestração (+4) depende de configuração e evidência real; testes (+3) cobrem hash/watermark/config; observabilidade (+3) exige criar dashboard a partir das consultas; não reivindicar bônus antes de comprovar. Diagrama: `docs/ARQUITETURA.md`. Contribuições: `CONTRIBUICOES.md`.

## Referências
- Repositório do professor: https://github.com/leivio/T4-INGESTAO-MODERNA-DADOS-
- Delta MERGE: https://docs.databricks.com/aws/en/delta/merge
- Extended JSON: https://www.mongodb.com/docs/languages/python/pymongo-driver/current/data-formats/extended-json/
- Serverless: https://docs.databricks.com/aws/en/compute/serverless/limitations

## Entrega e segurança Git
Siga SEND_WORK.md do professor: três execuções reais, screenshots em docs/evidencias e PR `[Trabalho Final] Nome do Grupo — Turma XX`. Para o teste com novos comentários, use preferencialmente seu próprio Atlas com sample_mflix completo; não escreva em cluster compartilhado sem autorização.
A busca `git log -p | grep -i "password\|uri\|secret\|token"` encontra também nomes de variáveis e documentação, não apenas valores. Revise as ocorrências localmente e use scanner de segredos, como Gitleaks, na branch e no histórico introduzido pelo grupo. O fork herda o histórico do professor; arquivos originais contêm credenciais aparentes, que não devem ser reproduzidas, publicadas novamente ou usadas sem autorização. Avise o professor em privado; não reescreva o histórico upstream. Nunca cole a saída bruta da busca no PR.
