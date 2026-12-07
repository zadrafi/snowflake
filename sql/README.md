# SQL setup for the AI_EXTRACT app

These scripts build `AI_EXTRACT_POC.DOCUMENTS`, the schema the Streamlit app reads
(`config.py` uses the session's current database and schema). Scripts 01-13 were
restored from the `poc/sql/` folder deleted in commit `0e75583`; `14_auto_classification.sql`
is new.

## Run order

| Step | Script | Role | What it does |
|---|---|---|---|
| 1 | `01a_setup_prereqs.sql` | ACCOUNTADMIN | Role `AI_EXTRACT_APP`, Cortex access, **account-wide** cross-region inference |
| 2 | `01_setup.sql` | AI_EXTRACT_APP | Database, schema, warehouse, `DOCUMENT_STAGE` |
| 3 | `02_tables.sql` | AI_EXTRACT_APP | `RAW_DOCUMENTS`, `EXTRACTED_FIELDS`, `EXTRACTED_TABLE_DATA` |
| 4 | `05_views.sql` | AI_EXTRACT_APP | Ledger and status views |
| 5 | `06_automate.sql` | AI_EXTRACT_APP | Extraction procedures, stream, task |
| 6 | `07a_streamlit_prereqs.sql` | ACCOUNTADMIN | Compute pool, PyPI external access integration |
| 7 | `07_deploy_streamlit.sql` | AI_EXTRACT_APP | Streamlit stage and app (or use `snow streamlit deploy` with `snowflake.yml`) |
| 8 | `08_writeback.sql` | AI_EXTRACT_APP | `INVOICE_REVIEW`, `V_DOCUMENT_SUMMARY` |
| 9 | `09_document_types.sql` | AI_EXTRACT_APP | `DOCUMENT_TYPE_CONFIG` + 5 seeded types |
| 10 | `09_line_item_review.sql` | AI_EXTRACT_APP | `LINE_ITEM_REVIEW`, `V_LINE_ITEM_DETAIL` |
| 11 | `11_alerts.sql` | AI_EXTRACT_APP | Extraction failure alert |
| 12 | `12_cost_views.sql` | AI_EXTRACT_APP | Cortex cost views |
| 13 | `13_cost_attribution.sql` | AI_EXTRACT_APP | Per-PDF cost attribution, page counts |
| 14 | `14_auto_classification.sql` | AI_EXTRACT_APP | Classification columns and procedures; repoints the task |
| 15 | `10_harden.sql` | ACCOUNTADMIN | Ownership transfer, privilege revokes, resource monitor. **Run last.** |

Optional: `03_test_single_file.sql` (manual smoke test) and `04_batch_extract.sql`
(invoice-only batch load; `CALL SP_EXTRACT_BY_DOC_TYPE('ALL')` covers every type).

Comments in some scripts mention `deploy_poc.sh`; that script was deleted with `poc/`
and is not part of this repo.

## Notes

- `14_auto_classification.sql` replaces the task from `06_automate.sql`. The old task
  never read its stream, so it fired every 5 minutes after the first file. The new
  task calls `SP_CLASSIFY_AND_EXTRACT()`, which consumes the stream first.
- Classification uses `AI_CLASSIFY` on documents, which is in Preview and needs
  cross-region inference (set in `01a`). It returns no confidence score, so
  `RAW_DOCUMENTS.classification_confidence` stays NULL.
- Files PUT straight to `DOCUMENT_STAGE` are picked up only after
  `CALL SP_REGISTER_STAGED_FILES();` (the Process New page registers its uploads itself).

## archive_ap_demo/

The previous scripts for a separate invoice-only demo (`AP_DEMO_DB.AP`). The app does
not use them; kept for reference.
