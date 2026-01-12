cosmosConfig = {
  "spark.cosmos.accountEndpoint": "https://<your-account-name>.documents.azure.com:443/",
  "spark.cosmos.accountKey": dbutils.secrets.get(scope="key-vault-scope", key="cosmos-key"),
  "spark.cosmos.database": "YourCosmosDatabaseName",
  "spark.cosmos.container": "YourCosmosContainerName",
  "spark.cosmos.read.inferSchema.enabled": "true"
}