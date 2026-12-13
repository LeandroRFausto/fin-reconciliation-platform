## Resumo da Alteração
<!-- Descreva o objetivo técnico e a fase do projeto relacionada -->

## Checklist Obrigatório (Engenharia, Segurança & FinOps)
- [ ] **FinOps:** Queries BigQuery utilizam *partition pruning* / projeção explícita (sem `SELECT *` em tabelas grandes) e não criam recursos 24/7 desnecessários.
- [ ] **Segurança & IAM:** Nenhuma credencial, `.env`, `*.tfvars` ou chave JSON de Service Account foi versionada; permissões seguem privilégio mínimo.
- [ ] **Data Contracts & Qualidade:** Contratos YAML, testes unitários (`pytest`), assertions Dataform e/ou testes dbt atualizados e passando.
- [ ] **Lint & Validação:** `ruff check`, `sqlfluff lint`, `terraform fmt/validate` e/ou `databricks bundle validate` executados sem erros.
