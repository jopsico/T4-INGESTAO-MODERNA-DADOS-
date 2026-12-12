# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Secrets (notebook separado, não executar no Job)
# MAGIC Se o Secret autorizado da Aula 05 já existe, execute apenas a célula de verificação. Caso contrário, a célula opcional usa a SDK do workspace e entrada oculta; se o compute não oferecer autenticação ou getpass, use a CLI autenticada: `databricks secrets create-scope conn-db` e `databricks secrets put-secret conn-db cnn-mongodb-sampleflix` (entrada interativa). Para a demo, use uma URI PRIVADA diferente e a chave `cnn-mongodb-demo-private`. Nunca versionar a URI, expor em saída ou configurar acesso para todos os usuários.
# COMMAND ----------
# Opcional: criação interativa; por segurança, desativada por padrão.
CRIAR_SECRET = False
SCOPE = "conn-db"
KEY = "cnn-mongodb-sampleflix"  # demo privada: cnn-mongodb-demo-private
if CRIAR_SECRET:
    from getpass import getpass
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient()
    if SCOPE not in {s.name for s in w.secrets.list_scopes()}:
        w.secrets.create_scope(scope=SCOPE)
    if KEY in {s.key for s in w.secrets.list_secrets(scope=SCOPE)}:
        raise RuntimeError("Secret já existe; não sobrescrever automaticamente")
    uri = getpass("URI MongoDB autorizada (entrada oculta): ")
    try:
        assert uri.startswith(("mongodb://", "mongodb+srv://")), "URI inválida"
        w.secrets.put_secret(scope=SCOPE, key=KEY, string_value=uri)
    finally:
        del uri
    print("Secret configurado")
# COMMAND ----------
print([s.name for s in dbutils.secrets.listScopes()])
print([s.key for s in dbutils.secrets.list("conn-db")])
# COMMAND ----------
assert dbutils.secrets.get(scope="conn-db", key="cnn-mongodb-sampleflix")
print("Secret da Aula 05 acessível")
