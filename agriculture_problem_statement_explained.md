# Agriculture Enterprise Lakehouse Challenge — Explained

## 1. What the problem statement means

The agriculture enterprise receives operational information from several systems, such as ERP or CRM applications, farm and crop systems, partner feeds, event streams, and scheduled file exchanges.

Today, people check these sources manually and investigate failures using spreadsheets and disconnected alerts. This creates four business problems:

1. **Slow decisions:** teams discover important issues after the data is already needed.
2. **Unreliable reporting:** users do not know whether a published number is complete and trustworthy.
3. **Repeated investigation:** engineers and business users investigate the same issue separately.
4. **Unsafe recovery:** retries or corrections may duplicate records, hide data loss, or change data without approval.

The challenge is to build a small but realistic data platform that makes the full data journey visible and repeatable. The platform should be configured through metadata and reusable logic, rather than requiring a new custom pipeline for every source.

In one sentence:

> Build a repeatable agriculture lakehouse that ingests multiple sources, preserves the evidence, validates and enriches the data, publishes trusted outputs, detects problems, explains them, and supports safe operational action.

## 2. What must be built

| Capability | What the prototype should demonstrate |
|---|---|
| Multi-source ingestion | At least two formats or feeds, for example CSV and JSON |
| Raw evidence | Original records, source name, file/batch ID, ingestion time, and checksum |
| Bronze layer | Append-oriented landing data with ingestion metadata |
| Silver layer | Typed, standardized, validated records plus rejected/quarantined records |
| Gold layer | Curated business-ready output, such as crop shipment or harvest performance |
| Incremental processing | Only new batches or records are processed on each run |
| Idempotency | Reprocessing the same batch does not create duplicate Gold records |
| Data quality | Schema, completeness, uniqueness, freshness, and reconciliation checks |
| Intelligence | Anomaly detection or operational-risk scoring with explainable inputs |
| AI assistance | Incident summary and suggested next action based on actual evidence |
| BI visibility | Pipeline health, quality results, affected records, and business impact |
| Operational workflow | Inspect an exception and approve or simulate a safe action |
| Auditability | Structured logs, run status, lineage, errors, and action history |

## 3. Recommended minimum viable product

Keep the scope deliberately small. A strong submission should complete one happy path and one controlled failure rather than partially implementing many sources.

### Suggested business scenario

Use a synthetic **harvest-to-shipment** dataset. Each record can represent a harvested lot or shipment:

- `record_id`
- `farm_id`
- `crop_type`
- `harvest_date`
- `quantity_kg`
- `quality_grade`
- `destination`
- `source_updated_at`

Use two synthetic sources:

1. A CSV export from an ERP or farm operations system.
2. A JSON partner feed containing shipment or quality information.

Add metadata configuration so the same ingestion and validation functions can serve both sources:

```yaml
source_name: partner_shipments
format: json
landing_path: data/incoming/partner_shipments
business_key: record_id
required_columns: [record_id, farm_id, crop_type, quantity_kg]
incremental_column: source_updated_at
target_table: gold.agriculture_shipments
```

## 4. Bronze, Silver, and Gold responsibilities

### Bronze — preserve what arrived

Bronze is the immutable or append-oriented record of the source input. Retain the original payload and add metadata such as `run_id`, `source_name`, `batch_id`, `ingested_at`, `source_file`, and `record_hash`.

Bronze answers: **What exactly did the source send us?**

### Silver — validate and standardize

Silver converts values to expected types, applies business rules, and separates valid from invalid records. Example rules:

- Required keys cannot be null.
- `quantity_kg` must be numeric and greater than zero.
- `harvest_date` must be a valid date and not unrealistically far in the future.
- `record_id` must be unique within the effective dataset.
- The source schema must contain the required columns.

Invalid rows should be retained in a quarantine table with the failure reason, not silently discarded.

Silver answers: **Which records are usable, and why did any record fail?**

### Gold — publish trusted business data

Gold contains records that meet the rules required by downstream consumers. It can include total quantity by crop and destination, quality-grade distribution, late-arrival indicators, data-quality status, and anomaly/risk score.

Gold answers: **What can business users safely use for decisions?**

## 5. Deliberately injected test conditions

| Injected condition | Expected response |
|---|---|
| Duplicate batch ID | Skip or safely reprocess without duplicate Gold rows |
| Invalid `quantity_kg = "unknown"` | Quarantine the row and report the validation failure |
| Missing required column | Mark the run as a schema failure and preserve the raw file |
| Late-arriving record | Accept it with a late-arrival flag and show freshness impact |
| Unexpected new source column | Record schema drift and require review or apply an explicit policy |

For a three-hour prototype, the clearest main fault is an invalid numeric value or a missing required column. A duplicate batch is useful for demonstrating idempotency.

## 6. Intelligence layer

Use a simple, explainable method. For example:

```text
risk_score =
    0.35 * normalized_error_rate
  + 0.25 * normalized_lateness_rate
  + 0.20 * normalized_duplicate_rate
  + 0.20 * normalized_volume_change
```

Alternatively, use a z-score or interquartile-range rule on batch volume, error rate, or average quantity.

Show the input metrics, formula or model approach, threshold, and a small validation proving that the injected bad batch receives a higher score than a normal batch. Do not present an unexplained AI answer as the model.

## 7. AI incident explanation

The AI capability should summarize evidence already captured by the pipeline. It should state what failed, the affected source/batch/table/record count, failed checks, business impact, recommended next step, and whether approval is required.

Example:

> Batch `partner_2026_12_19_02` was quarantined because 3 of 120 records contained non-numeric quantity values. The Gold shipment total is incomplete by the affected records. The batch is high risk because its error rate is 2.5 times the normal baseline. Recommended action: correct and resubmit the source file, then rerun the batch using the same batch ID. No records should be deleted automatically.

The explanation must be grounded in run metrics and record evidence, not invented facts.

## 8. BI view and operational interface

The BI view should answer:

- Did the latest pipeline run succeed?
- Which sources or batches failed?
- How many records were accepted, rejected, late, or duplicated?
- Which quality rules failed?
- What business output is affected?
- Is the issue better or worse than the previous run?

The operational page should let a reviewer select an incident, view failed checks and evidence, drill into affected records and raw payload, see the risk score inputs, approve a safe retry or run it in simulation mode, and view the resulting action in the audit log.

Any action that changes or deletes data must be approval-controlled or clearly demonstrated as safe test mode.

## 9. Architecture in plain language

```text
CSV source       JSON partner feed
     \                 /
      \               /
       Metadata-driven ingestion
                    |
              Bronze / raw evidence
                    |
           Validation and reconciliation
              /                    \
     Silver valid data       Quarantine + error log
              |
       Anomaly/risk scoring
              |
       Gold business output
          /              \
     BI dashboard   Exception application
                          |
               AI explanation + approved action
```

Every stage should carry `run_id`, `batch_id`, source information, and timestamps so a reviewer can trace a record from its source payload to its Gold representation.

## 10. Three-hour implementation plan

### First hour — working data path

- Generate synthetic CSV and JSON data.
- Create the metadata configuration.
- Implement ingestion into Bronze.
- Implement Silver validation and quarantine.
- Publish one Gold table.

### Second hour — reliability and intelligence

- Add incremental processing and duplicate-batch protection.
- Add schema, completeness, uniqueness, freshness, and reconciliation checks.
- Add structured run logs and status tables.
- Add a simple anomaly or risk score.
- Inject one controlled failure and verify the result.

### Third hour — visibility and demonstration

- Build the BI view or dashboard.
- Build a small exception-review page or operational interface.
- Generate an evidence-based AI incident explanation.
- Capture test evidence and record the demo.
- Write setup and reproduction instructions.

## 11. What the reviewer should see in the demo

1. Start with synthetic source files and metadata configuration.
2. Run a normal batch and show Bronze, Silver, and Gold results.
3. Trace one source record into the final Gold output.
4. Inject a controlled fault, such as an invalid quantity or duplicate batch.
5. Rerun the pipeline and show the detected issue.
6. Show affected records, raw evidence, failed checks, and reconciliation result.
7. Show that a retry is safe and does not duplicate Gold records.
8. Explain the risk score using its supporting metrics.
9. Open the dashboard and exception interface.
10. Show the AI incident summary and approval or safe-mode action.

## 12. Submission checklist

- [ ] Runnable source code
- [ ] Synthetic sample data or data-generation script
- [ ] Metadata configuration
- [ ] Bronze, Silver, and Gold outputs
- [ ] Incremental and idempotent processing
- [ ] Schema, completeness, uniqueness, freshness, and reconciliation checks
- [ ] Quarantine and raw evidence for bad records
- [ ] Structured logs and run-status records
- [ ] Anomaly/risk method with inputs and validation evidence
- [ ] BI or operational health view
- [ ] Exception inspection and safe action workflow
- [ ] Evidence-based AI incident explanation
- [ ] Setup and reproduction instructions
- [ ] Architecture diagram or architecture description
- [ ] Test evidence and demo recording

## 13. Important assumptions

- All data is synthetic or explicitly approved sample data.
- The prototype focuses on one business flow, such as harvest-to-shipment.
- Gold excludes records that fail mandatory quality rules, but every rejected record remains traceable in Bronze and quarantine.
- A retry never blindly appends a previously processed batch.
- Automated correction or deletion is not enabled by default.
- The anomaly model is intentionally simple and explainable because the goal is operational usefulness, not production-scale ML.

## Final takeaway

The judging target is not merely a successful data transformation. It is a trustworthy operational platform: one that shows what arrived, what was accepted or rejected, why a problem happened, which business outputs were affected, how risky the issue is, and what a human can safely do next.
