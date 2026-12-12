# Roteiro de evidências — pendentes de execução real

Execute preferencialmente todas as etapas no mesmo Atlas privado com `sample_mflix` completo e no mesmo destino Bronze novo. Não altere o cluster compartilhado sem autorização. O notebook de demo isolada é somente ensaio complementar.

1. `jobs/ingestion_job`: config_file=collections.json, collection=all. Valide as seis coleções em `jobs/bronze_job` com os mesmos parâmetros e UUID. A primeira carga comments é bootstrap completo embora rotulada incremental (modo configurado). Salve `docs/evidencias/execucao_01_full_load.png`.
2. Mesmo ambiente, collection=comments. Não altere origem. Esperado: lidos=0, gravados=0, SUCCESS e watermark inalterada. Valide com collection=comments e UUID correspondente. Salve `docs/evidencias/execucao_02_incremental_sem_novidades.png`.
3. Insira 1–3 comentários com IDs novos e BSON Date estritamente maior que a watermark, exclusivamente em cluster próprio/autorizado. Execute novamente collection=comments. Esperado: lidos e gravados iguais ao número inserido, watermark avançada, acumulado anterior + novos. Salve `docs/evidencias/execucao_03_incremental_com_dados.png`.

```sql
SELECT _ingestion_id, collection, load_type, watermark_inicial, watermark_final,
       qtd_lida_origem, qtd_gravada_destino, qtd_destino_acumulada, status, start_time
FROM bronze.sample_mflix.control_ingestion_log
ORDER BY start_time, collection;
```

Registre os UUIDs reais, contagens e status no PR. Volumes da documentação são aproximados: compare com count_documents real. Não publique documentos de usuários nem credenciais.

## Ensaio isolado opcional
`notebooks/05_demo_privada` e `config/demo.json` permitem 2, 0, 1 leituras/inserções em banco privado isolado. Isso não substitui as evidências das seis coleções reais.
