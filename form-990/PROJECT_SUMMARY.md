# Automate Form 990 collection and reporting for producing NPAs

**Status** · Local pilot validated and code merged. Full-roster validation and Fabric deployment are pending.

## Objective

Automate collection of public Form 990 filings for active producing nonprofit agencies (NPAs). Give analysts queryable financial data across organizations and tax periods for revenue and expense, balance sheet, and trend reporting.

## Work completed

- Confirmed the IRS publishes CSV filing indexes and original e-file XML in ZIP archives. The downloads require no IRS account or API key.
- Built a Python workflow that matches the roster's Tax ID to the IRS EIN, filters by tax period, retrieves matching XML, and caches returns by IRS filing object ID. It supports historical backfills and index refreshes for newly published, late, and amended filings.
- Added CSV outputs for financial summaries, detailed filing amounts with XML field paths, and coverage by EIN and tax year. The coverage output reports unsupported forms and records whose XML could not be located.
- Validated the pilot against five standard Form 990 returns covering tax years 2020–2024 for one nonprofit. The run extracted 631 financial amounts. All 43 selected values checked against screenshots of a reference workbook matched at the displayed precision. The original workbook formulas were unavailable.
- Reproduced the five-year results from cached filings and verified a live IRS index refresh. Merged the workflow and local setup instructions into `main`. [Merged pull request](https://github.com/theenduser009/sam-gov-fabric/pull/1) · [Run instructions](README.md)

## Remaining work and acceptance criteria

1. Run the workflow with the full active producing NPA roster. Account for every requested EIN and tax year in the coverage report.
2. Reconcile the financial results against the reference workbook where available. Confirm category mappings, trend formulas, and which filing version to use for reporting when a period has multiple returns.
3. Run the workflow from a Fabric notebook with an attached Lakehouse. Retain source XML in **Files** and publish financial summaries, line items, and coverage as Delta tables. Verify that a rerun produces no duplicate filing records.
4. After validation, enable the Fabric schedule and verify one scheduled refresh. Record row counts, coverage gaps, and run status for review.

## Current scope

The parser handles standard Form 990 e-files. Other types such as Form 990-EZ and 990-PF are reported in coverage and need separate mappings. The Python workflow currently writes CSVs. Fabric tables and scheduling have yet to be deployed.

[IRS Form 990 series downloads](https://www.irs.gov/charities-non-profits/form-990-series-downloads)
