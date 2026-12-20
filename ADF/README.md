# Azure Data Factory resources

Layout used by Data Factory's Git integration: connect the factory to this repository with root folder `/ADF`
(Manage > Git configuration) and the linked services, datasets, pipelines and trigger appear in the studio.

Replace the placeholders in angle brackets (`<storage-account>`, `<key-vault-name>`, `<databricks-workspace>`,
`<job-id>`) with your own values. No secret is stored here: the SQL connection string comes from Key Vault, the
Data Lake uses the factory's managed identity, and Databricks is called with the factory's managed identity
(add it to the workspace with permission to run the job).
