# Automate IRS Form 990 reporting for active producing NPAs in Microsoft Fabric

## User story

As a business intelligence analyst, I want public IRS Form 990 data for the active producing nonprofit agencies (NPAs) available in Microsoft Fabric so I can compare their financial results across tax periods and see where filings are missing.

## Requirements

1. **Confirm the reporting scope.** Use the business owner's approved active producing NPA roster. Agree on the tax years, required workbook fields and formulas, supported form types, and refresh cadence. Confirm which filing to use for reporting when an EIN has multiple returns for the same tax period.
2. **Prepare the roster.** Load the account names and Tax IDs from an approved location. Normalize valid Tax IDs to nine-digit EIN strings and preserve leading zeros. Keep the roster version used for each run. Look up each EIN once, even if several roster entries share it. Report missing and invalid EINs.
3. **Retrieve and validate the filings.** Build a process that matches roster EINs against public IRS filing indexes and extracts the corresponding XML from IRS ZIP archives. Select by tax period and check the relevant publication years for late filings. Run the process with the full roster to measure historical coverage and identify missing, unsupported, or unreadable returns. The IRS downloads require no API key.
4. **Build the Fabric ingestion notebook.** Parameterize the roster location, tax-year scope, and run mode. Land the original filing XML in Lakehouse **Files**. Keep the IRS filing ID, source archive, form type, tax-period dates, and ingestion time so each record can be traced to its source.
5. **Map and publish the reporting data.** Use the reference workbook to define revenue and expense categories, opening and closing balance-sheet figures, changes in balances, and financial trends. Document the source or calculation for each measure. Preserve the distinction between an unavailable amount and a reported zero. Write the following Delta tables to the Lakehouse and make them available to authorized analysts through Fabric notebooks and the SQL analytics endpoint.

   | Dataset | What it contains |
   | --- | --- |
   | Financial summary | One selected reporting filing per EIN and tax period, with the agreed financial measures and source filing ID. |
   | Filing detail | Reported line items linked to their original filing. Keep original and amended versions for review. |
   | Filing coverage | One result per requested EIN and tax year. Show whether the filing loaded, no filing was found, an unsupported form was found, or retrieval or parsing failed. Report roster exceptions as well. |

6. **Backfill and reconcile.** Load the historical periods in Fabric. Reconcile the roster and filing counts to the coverage results. Compare a representative sample of published figures and calculated trends against the reference workbook and IRS filings. Resolve or document exceptions with the business owner.
7. **Schedule incremental refreshes.** Configure a Fabric pipeline to refresh the relevant IRS indexes and process new filing IDs, including late and amended returns for prior periods. Retain earlier filing versions and apply the agreed reporting selection rule. Make reruns safe by deduplicating on the IRS filing ID. Record run status, counts, and exceptions. Keep the last successful reporting data available while failed work is retried.
8. **Verify production and hand off.** Confirm the scheduled run can read the roster, reach the IRS source, and write to the Lakehouse. Verify analyst access and document how to check coverage, investigate failures, and rerun a load. Identify who owns the roster, monitors runs, and signs off on the reporting data.

## Acceptance criteria

- Every entry in the approved roster is accounted for. Duplicate EINs are looked up once, and invalid or missing Tax IDs appear in the exceptions.
- The agreed historical tax years are loaded and each eligible EIN and year has a coverage result. Unsupported forms and retrieval or parsing failures are visible.
- The business owner approves the financial fields, trend calculations, and reconciliation against the reference workbook and source filings.
- Authorized analysts can query the summary, detail, and coverage tables and trace reported values to the original IRS filings.
- Reprocessing the same inputs creates no duplicate filing versions or reporting rows. A late or amended filing updates the appropriate historical period according to the agreed rule, and earlier versions remain available.
- A scheduled Fabric refresh completes successfully and records the run status, counts, and exceptions. The support owner can follow the documented retry and recovery steps.
