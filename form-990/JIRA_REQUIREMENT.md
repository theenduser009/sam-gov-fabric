# Build a Form 990 financial reporting workflow for active producing NPAs

## User story

As a data engineer, I want to build a workflow that retrieves public IRS Form 990 filings for the active producing nonprofit agencies (NPAs) on the approved roster and publishes their financial data in Microsoft Fabric, so analysts can compare organizations and fiscal periods and see where filings are missing.

## Inputs

- **Approved active producing NPA roster.** The required columns are `Account Name` and `Tax ID`. The roster determines which NPAs are in scope. The Tax ID is used as the EIN for filing lookup.
- **IRS Form 990 e-file data.** The IRS publishes CSV filing indexes and ZIP archives containing the original XML returns. Public downloads require no IRS account or API key.
- **Reference financial workbook.** Use its Revenue and Expense, Balance Sheet, and Financial Trends Analysis tabs to agree on reporting fields and calculation rules. The requested tax years must be configurable.

## Use cases and expected behavior

1. **Find filings for the roster.** When an operator supplies the roster and a tax-year range, validate and normalize EINs as nine-digit text. Look up each EIN once and retain the roster entries it represents. Match IRS index records by EIN and tax period. Search the relevant IRS publication years so late filings can be found. Report missing or invalid Tax IDs without dropping the affected roster entries from the reconciliation.
2. **Retrieve and verify source returns.** When a filing matches the request, retrieve its original XML and capture the IRS filing ID, form type, fiscal-period dates, source archive, and retrieval timestamp. Use standard Form 990 XML for financial extraction. If the only available return is a different form, such as 990-EZ or 990-PF, report its form type and coverage status. Distinguish an absent filing from one that was found but could not be downloaded or parsed.
3. **Produce financial results that analysts can compare.** Extract the agreed revenue and expense line items, opening and closing balance-sheet amounts, and financial trends. Examples include total revenue, program service revenue, total expenses, program and administration expenses, total assets, liabilities, net assets, and year-over-year revenue change. Use the fiscal periods stated on the filings. Leave unavailable values blank and preserve reported zeros. Document the source field or calculation for every reporting measure.
4. **Run a backfill and publish it in Fabric.** Support a local validation run that emits financial summary, filing detail, and coverage CSVs. In Fabric, run the ingestion through a notebook, land the original XML in Lakehouse **Files**, and publish the reporting datasets as Delta tables. Analysts must be able to query them in a Fabric notebook and through the Lakehouse SQL analytics endpoint.
5. **Refresh the data and handle amendments.** Run a Fabric pipeline on the agreed schedule. Refresh the IRS indexes, process new filing IDs, and include late or amended returns for periods already loaded. Keep each distinct filing for audit and apply the agreed rule for which version appears in the financial summary. Reprocessing the same files must leave the row counts unchanged. Capture run status, counts, and exceptions so an operator can reconcile a run and retry failures.

## Required outputs

| Output | Expected rows |
| --- | --- |
| **Financial summary** | One reporting row per EIN and fiscal period, with the agreed financial measures and source filing ID. |
| **Filing detail** | One row per extracted line item and source filing version, with its XML field path and reported amount. |
| **Filing coverage** | One status per requested EIN and tax year, plus roster exceptions for invalid or missing EINs. |
| **Source files and run log** | Original XML identified by IRS filing ID, together with the roster version, run status, and counts used to reconcile the load. |

## Acceptance criteria

- With an approved roster and tax-year range, the workflow accounts for every roster entry and returns an explicit coverage result for every valid EIN and requested year.
- The developer reconciles a sample of source returns against the three workbook tabs. The business owner confirms the measures and formulas, and any unavailable fields are documented.
- An analyst can query the Fabric tables by EIN and fiscal period and trace a reported number to its original IRS filing.
- A repeat run produces no duplicates. A test with a new late or amended filing updates coverage and the selected reporting row as applicable, while earlier versions remain available.
- The first scheduled refresh is verified in Fabric. The handoff explains where to find the tables and run results, how to check coverage, and how to rerun a failed load.
