# AGENTS.md — Urban Mobility Data Platform

## 1. Project overview

Urban Mobility Data Platform is a data engineering project for ingesting, storing, transforming, and analyzing urban mobility datasets.

The project uses technologies including Python, SQL, ClickHouse, dbt, and custom MCP tools.

Before making changes:
- Review the relevant repository structure and documentation.
- Follow existing architecture and coding conventions.
- Do not assume that a component exists without checking.
- Prefer simple, maintainable, and reproducible solutions.
- Avoid introducing unnecessary infrastructure or dependencies.

## 2. Development principles

- Make focused, incremental changes.
- Preserve existing functionality unless modifications are explicitly requested.
- Reuse existing utilities and patterns.
- Avoid unrelated refactoring.
- Explain significant architectural decisions and trade-offs.
- Prefer automation over repetitive manual procedures.
- Keep implementation complexity proportional to the task.

## 3. ClickHouse metadata and MCP

### Preferred metadata access

For routine ClickHouse schema inspection:

1. Prefer the configured ClickHouse MCP server.
2. Use `describe_clickhouse_table(database, table)` to inspect columns, data types, defaults, and key metadata.
3. Avoid equivalent direct SQL queries when MCP already provides sufficient information.
4. If MCP is unavailable, report the limitation and use authorized direct SQL when appropriate.
5. Do not repeatedly retry a failing MCP connection without investigating the cause.

### Direct SQL

Use direct SQL for tasks beyond the MCP server's capabilities, including:

- Data validation and quality checks
- Query performance investigation
- dbt troubleshooting
- Data transformation and engineering
- ClickHouse system diagnostics
- Investigations requiring information not exposed through MCP

MCP is the preferred interface for routine metadata inspection, not a replacement for SQL.

## 4. Database security

- Follow the principle of least privilege.
- Use dedicated database accounts for separate workloads.
- Use the dedicated `mobility_mcp_reader` account for ClickHouse MCP metadata access. Do not substitute application or administrative database credentials.
- Never expose credentials in logs, output, or source code.
- Never commit secrets or local environment files.
- Never bypass MCP permissions using another database account merely to obtain restricted information.
- Keep the unauthenticated Streamable HTTP MCP endpoint bound to `127.0.0.1`. Do not expose it publicly without an approved authentication and transport-security design.
- Follow the approval boundaries in Section 10 for database operations and security changes.
- Protect persistent ClickHouse data and publication state.

## 5. Data engineering workflow

- Preserve existing ingestion and transformation behavior.
- Maintain reproducibility and traceability.
- Preserve idempotency where required.
- Follow established dbt modeling conventions.
- Consider incremental processing, partitioning, and sorting-key design when relevant.
- Validate changes using appropriate tests.
- Avoid unnecessary full reloads or data reprocessing.
- Do not reset publication state without explicit authorization.

## 6. Testing and validation

- Add or update tests for new functionality.
- Run relevant tests after modifications.
- Distinguish unit tests from integration tests.
- Do not claim tests passed unless they were executed successfully.
- Report test failures and unresolved issues.
- Avoid destructive tests against persistent datasets.
- Prefer the smallest sufficient test scope before running broader regression suites.

## 7. Git workflow

- Inspect Git status before modifying files.
- Preserve unrelated uncommitted changes.
- Keep changes focused on the assigned task.
- Follow the approval boundaries in Section 10 for commits and pushes.
- Provide a summary of changed files and test results before requesting approval.

## 8. Documentation

- Keep documentation consistent with implementation.
- Update relevant documentation when behavior or configuration changes.
- Document new environment variables.
- Keep operational procedures reproducible.
- Reference existing detailed documentation rather than duplicating it in this file.

## 9. Task completion reporting

After completing a task, report:

1. What was implemented.
2. Files created or modified.
3. Tests executed and their results.
4. Security or compatibility concerns.
5. Remaining manual steps.
6. Decisions requiring user approval.

Do not silently expand task scope.

## 10. Human approval boundaries

Request explicit approval before:

- Destructive or irreversible database operations
- Database user, privilege, or security-setting changes
- Significant infrastructure changes
- Modification of existing credentials
- Git commits and pushes

Routine read-only inspection and normal local development do not require separate approval unless the assigned task specifies otherwise.

## 11. Project priorities

Prioritize Data Engineering outcomes over unnecessary infrastructure work.

Use DevOps and platform engineering practices where they are needed for reliability, reproducibility, or security, without expanding the project into unrelated infrastructure development.

Respect the current project milestone and avoid unrelated work.
