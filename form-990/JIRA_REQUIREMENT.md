# Automate IRS Form 990 reporting for active producing NPAs in Microsoft Fabric

## User story

As a business intelligence analyst, I want to query historical and newly published IRS Form 990 filings for the active producing nonprofit agencies (NPAs) on the approved roster so I can compare financial results across organizations and years and see where filing data is missing.

## Background

The Python workflow in `form-990` already matches EINs to public IRS filing indexes, downloads e-file XML, and writes local financial summary, filing detail, and coverage CSVs. It was tested on five standard Form 990 returns for tax years 2020–2024 for one reference NPA. All 43 selected values checked against the workbook screenshots matched at the displayed precision. This story covers full-roster validation and production deployment in Fabric.

## Requirements

1. **Validate the roster.** Use the business owner's active producing NPA roster as the source of which organizations to include. Read `Account Name` and `Tax ID`, normalize Tax IDs as nine-digit EIN strings, and retain leading zeros. Retrieve filings once per EIN even if multiple roster entries share it. Track invalid or missing Tax IDs and the roster version used for each run.
2. **Run the full-roster validation locally.** Use the existing Python workflow to assess filing availability for the agreed tax years. Review missing filings, unsupported forms, and download or parse failures. Compare a sample of the financial results with the reporting workbook and agree on the field mappings and exception handling before production deployment.
3. **Backfill the agreed tax years in Fabric.** Adapt the Python code for a Fabric notebook attached to the target Lakehouse. Match roster EINs to the public IRS indexes and retrieve matching XML from IRS ZIP archives. Select by filing tax period and search the relevant IRS publication years for late filings. Preserve the original XML in Lakehouse **Files**, along with the filing ID, source archive, form type, and ingestion timestamp. Public IRS downloads require no IRS account or API key.
4. **Map the financial data.** Map the agreed revenue and expense categories, opening and closing balance-sheet figures, balance changes, and financial trends such as revenue growth and expense ratios. Use actual fiscal-period dates. Preserve the distinction between a reported zero and an unavailable value. Document each metric's source field or formula and any item that cannot be derived from the filings.
5. **Publish the reporting tables.** Write the datasets below as Delta tables and verify analysts can query them from a Fabric notebook and the Lakehouse SQL analytics endpoint.

   | Dataset | Row definition and contents |
   | --- | --- |
   | Financial summary | One selected reporting filing per EIN and tax period, with financial measures and the source filing ID. |
   | Filing detail | Reported line items tied to their source fields and IRS filing IDs. Keep original and amended filing versions for audit. |
   | Filing coverage | One result per requested EIN and reporting year. Distinguish loaded, no filing found, unsupported form, and indexed filing that could not be retrieved or parsed. Record roster validation exceptions separately. |

6. **Configure incremental refresh and recovery.** Schedule a Fabric pipeline at the agreed cadence to refresh the relevant IRS indexes and process filing IDs that have not already been loaded. Include late and amended returns for older tax periods. Use the IRS filing ID to prevent duplicate versions and apply the agreed version-selection rule to the reporting table. Save run status, input and output counts, coverage exceptions, and the last successful refresh. Keep the last successful reporting data available if a run fails and make the failed work safe to retry.
7. **Verify production and hand off.** Confirm the Fabric runtime can reach the IRS hosts, read the approved roster, and write to the Lakehouse. Test the pipeline end to end with a small production-scope batch, complete the backfill and reconciliation, verify the first scheduled run, and document how to check results and rerun failed work.

## Acceptance criteria

- Every approved roster entry is accounted for. Valid EINs are retrieved once per lookup scope, and missing or invalid EINs appear in the exceptions.
- Every requested EIN and reporting year has a coverage outcome. Loaded filing counts reconcile to the retained source records.
- The reference NPA's 2020–2024 results reproduce the verified figures. The business owner approves the required financial fields, formulas, and treatment of unavailable values.
- Analysts can query all three Lakehouse tables and trace a reported amount to the source filing.
- Rerunning the same input creates no duplicate filing versions or financial summary rows. Test cases for late and amended filings update the correct period and retain the previous version.
- The first scheduled Fabric run is verified. Run status, filing counts, exceptions, and retry instructions are available to the support owner.

## Decisions before production deployment

- Confirm the production tax-year range, workbook field and formula list, and reporting version rules where an EIN has multiple filings for one period.
- The existing parser supports standard Form 990 e-file XML. Confirm whether 990-EZ, 990-PF, or other forms need financial mappings for this release. Until mapped, show them in the coverage output as unsupported.
- Confirm the approved roster location and owner, Fabric workspace and Lakehouse, refresh cadence, analyst access, and who reviews exceptions and approves the release.
