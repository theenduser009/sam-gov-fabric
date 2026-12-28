# Run Form 990 in Fabric

Import `Form_990_Fabric.ipynb` as a PySpark notebook and pin the destination Lakehouse as its default. Put the approved NPA roster at `Files/form-990/input/roster.csv`. It needs `Tax ID` and `Account Name` headers. Keep Tax IDs as text to preserve leading zeros. The repository's sample `roster.csv` can be used for an Able Force test.

## Schedule the notebook

1. Run it once from top to bottom with the default Lakehouse attached. Check `form990_financials` and `form990_coverage` under Tables.
2. Add the notebook to a Fabric Data Factory pipeline using a Notebook activity. Enable inline installation for the existing dependency cell by setting the Boolean base parameter `_inlineInstallationEnabled` to `True`. If your team manages dependencies with a published Fabric Environment, install `inflate64==1.0.4` there, attach it, and remove the inline install cell from the scheduled notebook.
3. Run the pipeline on demand once. Set a weekly schedule after the test passes. Use one schedule for this notebook and Lakehouse.

The default settings need no annual edits. Leaving `tax_years` blank processes the current and previous two years based on the fiscal period end. The notebook refreshes the IRS indexes from the earliest requested tax year through the current calendar year. Leave `irs_index_years` blank for this behavior. Set `tax_years = "2024"` or `tax_years = "2020-2023"` for a manual backfill and restore the blank value for scheduled runs.

## How published filings are found

The IRS publishes a CSV index of filings and ZIP archives containing the XML. A filing for a December 2025 period can be published in a 2026 ZIP. The notebook checks the two most recent archive years for ZIP batches published after the latest indexed batch. It downloads a new batch once, caches a small manifest of its filing headers, and selects matching filings by EIN and tax period. The manifest is refreshed if the IRS archive version changes. A return found this way has its IRS ZIP URL and a blank `index_year` until the IRS CSV lists it.

The index refresh also catches later filings and amendments in the rolling window. This ZIP check handles newly listed trailing batches. If an already indexed batch has an incomplete CSV, the normal refresh picks up additional entries when the IRS lists them.

## Find the results

`Files/form-990/output` holds `financials.csv`, `filing_amounts.csv`, and `coverage.csv` for the latest run. Raw IRS XML is cached under `Files/form-990/cache/xml`. The publish cell merges the three CSVs into `form990_financials`, `form990_filing_amounts`, and `form990_coverage`. Previously loaded years are retained. A retry updates by IRS filing ID and XML field path without duplicating rows. Original and amended filings with different IRS IDs remain distinct.

In `form990_coverage`, `indexed` counts matches in the IRS CSVs checked in the current run. `loaded` counts filings already in the financials table for the roster EIN and tax year. A filing can be loaded from an IRS ZIP before it is indexed. Zero loaded filings is a coverage gap, and financial amounts remain absent for that year.

```sql
SELECT tax_year, COUNT(*) AS filings
FROM dbo.form990_financials
GROUP BY tax_year
ORDER BY tax_year;
```
