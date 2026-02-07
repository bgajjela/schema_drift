# AWS Schema Drift Monitor (PoC)

Deterministic schema-drift monitor that compares contract schemas (JSON in S3) against AWS Glue Data Catalog schemas, writes diff artifacts to S3, and produces HTML + Markdown reports. This pattern scales to larger environments because it operates on metadata, not data files.

## Table of contents

- [Overview](#overview)
- [How it works](#how-it-works)
- [Architecture](#architecture)
- [Repository layout](#repository-layout)
- [Prerequisites](#prerequisites)
- [Configuration](#configuration)
- [Deployment (AWS CLI only)](#deployment-aws-cli-only)
- [Upload contracts and registry](#upload-contracts-and-registry)
- [Run on-demand](#run-on-demand)
- [Drift triage agent (MVP)](#drift-triage-agent-mvp)
- [Outputs](#outputs)
- [Sample reports](#sample-reports)
- [Sample data sources](#sample-data-sources)
- [Limitations](#limitations)
- [Requirements](#requirements)
- [IAM and permissions](#iam-and-permissions)
- [Developer workflow](#developer-workflow)

## Overview

This project monitors drift by comparing a versioned contract to the current Glue schema per table. It supports single-table mode and registry-driven multi-table monitoring.

## How it works

1. Load contract JSON from S3.
2. Guardrail: check `data_location` prefix in S3. If no files exist, mark `NO_DATA` (not drift) and write a report.
3. Ensure Glue DB/table exist (create if missing) using the contract.
4. Read Glue schema and compute drift vs contract.
5. Write a diff JSON to S3.
6. Invoke `ReportGeneratorFunction` asynchronously to render:
   - `reports/<db>.<table>/<run>.report.md`
   - `reports/<db>.<table>/<run>.report.html`
   - `reports/<db>.<table>/latest.html`
   - `index.html`
7. Invoke `TriageAgentFunction` asynchronously with `diff_s3` for governance triage:
   - `diffs/<db>.<table>/<run>.triage.json`
   - `diffs/<db>.<table>/<run>.triage.md`

## Architecture

- Contracts stored in S3 (JSON).
- `SchemaDiffFunction` Lambda reads contracts, compares with Glue, and writes diffs.
- `ReportGeneratorFunction` Lambda renders deterministic HTML/Markdown from diff artifacts.
- `TriageAgentFunction` Lambda reads diff artifacts and writes governance triage artifacts.
- S3 hosts diffs and reports for audit and review.

## Repository layout

- `src/schema_diff/` - Lambda that computes diffs and writes artifacts.
- `src/report_generator/` - Lambda that renders deterministic HTML reports.
- `src/shared/` - Shared logic (single source of truth for diff rules).
- `src/triage_agent/` - Governance triage agent (read-only, LLM-assisted interpretation).
- `contracts/` - Example contracts (parks + schools).
- `configs/tables.json` - Registry (Pattern A) for multi-table monitoring.
- `docs/` - Deployment and IAM prerequisites.

## Prerequisites

- AWS CLI configured with credentials for your account.
- S3 bucket(s) for contracts and reports (can be the same bucket).
- Permissions required for CloudFormation, IAM, Lambda, EventBridge, Glue, and S3 (see `docs/IAM_PREREQS.md`).

## Configuration

Single-table mode (defaults):
- `ContractBucket`
- `ReportBucket`

Multi-table mode (registry-driven):
- `RegistryBucket`
- `RegistryKey` (defaults to `configs/tables.json`)
- `MaxTablesPerRun`

Triage agent (local/Lambda invocation payload driven):
- `LLM_PROVIDER` (`mock` or `openai`)
- `LLM_MODEL` (default `gpt-4o-mini`)
- `LLM_TEMPERATURE` (default `0.1`, clamped to `0.0-2.0`)
- `OPENAI_API_KEY` or `LLM_API_KEY` (required for `openai`)
- `OPENAI_BASE_URL` (optional, defaults to `https://api.openai.com/v1`)
- `MOCK_PROVIDER_MODE` (`valid` or `invalid`)

CloudFormation parameters for Lambda handoff:
- `TriageLLMProvider` (`mock` or `openai`)
- `TriageLLMModel`
- `TriageLLMTemperature`
- `TriageOpenAIBaseUrl`
- `TriageLLMApiKey` (optional; `NoEcho`)

## Deployment (AWS CLI only)

1) Package

```bash
aws cloudformation package --region us-east-1 --template-file template.yaml --s3-bucket YOUR_BUCKET --output-template-file packaged.yaml
```

2) Deploy

Single-table mode:

```bash
aws cloudformation deploy --region us-east-1 --stack-name schema-drift-stack --template-file packaged.yaml --capabilities CAPABILITY_IAM CAPABILITY_NAMED_IAM --parameter-overrides ContractBucket=YOUR_BUCKET ReportBucket=YOUR_BUCKET
```

Multi-table mode:

```bash
aws cloudformation deploy --region us-east-1 --stack-name schema-drift-stack --template-file packaged.yaml --capabilities CAPABILITY_IAM CAPABILITY_NAMED_IAM --parameter-overrides ContractBucket=YOUR_BUCKET ReportBucket=YOUR_BUCKET RegistryBucket=YOUR_BUCKET RegistryKey=configs/tables.json MaxTablesPerRun=50
```

## Upload contracts and registry

Upload all included contracts:

```bash
./scripts/upload_contracts_all.sh
```

Upload registry:

```bash
./scripts/upload_registry.sh
```

## Run on-demand

```bash
aws lambda invoke --region us-east-1 --function-name <SchemaDiffFunctionPhysicalName> --payload '{}' /tmp/schema_out.json
cat /tmp/schema_out.json
```

The schema run triggers both downstream Lambdas asynchronously:
- `ReportGeneratorFunction`
- `TriageAgentFunction`

## Drift triage agent (MVP)

The triage agent is a separate, read-only component that consumes an existing drift diff JSON and produces governance-aware outputs:

- `risk_level` (`LOW|MEDIUM|HIGH`)
- `summary`
- `recommended_actions` (ordered)
- `notifications` (`team` + `reason`)

Design notes:
- Drift detection logic is not modified.
- LLM provider is interface-driven (`LLMProvider`) and selected by environment.
- Deterministic risk floors are enforced:
  - `BREAKING` + `tier=gold` => `HIGH`
  - LLM cannot lower risk below policy floor.
- If LLM output is invalid, the agent falls back to a safe schema-valid response.

Run locally:

```bash
LLM_PROVIDER=mock python -m triage_agent.handler --diff /tmp/sample.diff.json --table transactions
```

Output files are written next to the input diff path:
- `/tmp/sample.diff.triage.json`
- `/tmp/sample.diff.triage.md`

## Outputs

- Diffs: `diffs/<db>.<table>/*.diff.json`
- Triage artifacts: `diffs/<db>.<table>/*.triage.json` and `*.triage.md`
- Reports: `reports/<db>.<table>/*.report.html` and `reports/<db>.<table>/latest.html`
- Index: `index.html`
- Triage (local agent): `*.triage.json` and `*.triage.md`

## Sample reports

Static HTML examples for documentation:

- [Parks sample report](sample_screenshots/parks.html)
- [CPS schools sample report](sample_screenshots/cps_schools.html)

## Sample data sources

The files in `sample_data/` are derived from public datasets on the City of Chicago Data Portal:

- Parks data: https://data.cityofchicago.org/d/ejsh-fztr
- Schools data: https://data.cityofchicago.org/d/twrw-chuq

If you plan to publish this repo, confirm the applicable data licenses or replace these files with synthetic samples.

## Limitations

- Drift is detected when the Glue schema changes or differs from the contract.
- If upstream data changes but Glue is not updated (no crawler or schema update), the monitor will not detect it.
- This is an expected constraint of a metadata-first approach, not a data-quality validation.

## Requirements

Functional:
- Compare Glue catalog schema to a versioned contract per table.
- Classify changes into SAFE, RISKY, BREAKING.
- Produce human-readable reports in HTML/Markdown.
- Registry-driven multi-table monitoring (single scheduled run).

Non-functional:
- Deterministic output (no dependency on access/quotas).
- Low cost (metadata-only; no data scans).
- Clear failure modes (`ERROR` and `NO_DATA` reports).
- Least-privilege IAM for S3, Glue, Lambda invoke.

## IAM and permissions

See `docs/IAM_PREREQS.md` for required AWS services, deployment permissions, and bucket policy guidance.

## Developer workflow

Make targets are optional helpers; the AWS CLI instructions above are the source of truth.

```bash
make build
make deploy
make localtest
```
