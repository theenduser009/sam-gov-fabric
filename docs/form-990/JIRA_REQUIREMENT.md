# Build a Fabric notebook for IRS Form 990 reporting

**Owner** · Binod Karki, Data Engineer

## Feature description

Automate the collection and reporting of public IRS Form 990 filings for active producing nonprofit agencies (NPAs). A Microsoft Fabric notebook will match EINs from the approved roster to IRS filings, backfill the agreed tax years, and pick up newly published or amended returns on a schedule.

Publish revenue and expense figures, balance sheet data, financial trends, and filing coverage in the Fabric Lakehouse. Analysts will be able to compare organizations and tax periods in one place, see which filings are missing, and trace each reported figure to its original IRS return.

## User story

As the data engineer assigned to this work, I will build and operate a Python workflow in a Microsoft Fabric notebook that retrieves public IRS Form 990 filings for active producing nonprofit agencies (NPAs) and publishes their financial data in the Lakehouse. Analysts need to compare organizations and fiscal periods, check filing coverage, and trace reported figures back to the original IRS return.

## 1. Study the source and confirm the reporting requirements

- Use the approved **active producing NPA roster** to determine which organizations are in scope. The roster provides `Account Name` and `Tax ID`. Use the Tax ID as the EIN to match IRS records. Confirm the production tax-year range and where the roster will be maintained.
- Review the reference workbook’s **Revenue and Expense**, **Balance Sheet**, and **Financial Trends Analysis** tabs. Agree on the required fields, formulas, and how to handle unavailable amounts. Store missing values as null and preserve reported zeros.
- The IRS publishes CSV indexes and ZIP archives of public e-file XML. The index identifies a filing by EIN, tax period, form type, and IRS object ID. Search by tax period across the relevant publication years so late filings are included. These downloads require no IRS account or API key.
- Extract standard Form 990 in this story. Report other indexed forms, such as 990-EZ and 990-PF, in coverage so the business owner can see where additional mappings are needed.

## 2. Use sample data to verify the field mapping

Use the roster layout, example financial workbook, and five public Able Force, Inc. Form 990 XML returns for tax years **2020–2024** as the reference. The Python validation extracted **631 financial amounts** and matched **43 values** checked against the workbook screenshots. The production mapping still needs confirmation against the full workbook and its formulas.

| Area | Example from the 2024 return |
| --- | ---: |
| Revenue and expenses | Total revenue $2,470,930, total expenses $3,228,802 |
| Balance sheet | Ending assets $679,034 |
| Financial trends | Revenue decreased 9.5% from the prior year |
| Coverage | Five supported tax periods loaded for the sample EIN across 2020–2024 |

Validate that summary values, detailed line items, opening and closing balances, and calculated trends can all be traced to the correct filing and fiscal period.

## 3. Run the Python download and transformation in Fabric

Use one Fabric PySpark notebook for the data processing. Bring the Python modules into the notebook environment and attach the target Lakehouse. Configure the approved roster path, tax-year range, IRS index years, and backfill or refresh mode as notebook parameters.

| Python component | What it does |
| --- | --- |
| `run_pilot.py` | Reads the roster, normalizes EINs, matches IRS index entries, retrieves filing XML through the archive reader, parses amounts and dates, calculates selected trends, and reports coverage. Wire this logic into the Fabric notebook. |
| `irs_archives.py` | Downloads IRS indexes and retrieves selected XML members from IRS ZIP files using HTTP range requests. It avoids downloading entire archives when range requests are supported. |
| `requirements.txt` | Specifies the decompression dependency for older IRS ZIP files. Make it available in the Fabric execution environment. |

The notebook runs these steps in order.

1. Read the roster from Lakehouse **Files** or the approved source. Normalize Tax IDs to nine-digit strings, preserving leading zeros. Process shared EINs once while retaining their roster associations. Record invalid or missing EINs for review.
2. Download the required IRS CSV indexes. Match valid EINs and tax periods, then locate each return by its IRS object ID and archive. Cache the matched XML so subsequent runs can reuse it.
3. Parse the standard Form 990 XML. Extract revenue, expenses, and opening and closing balances. Calculate the agreed trends. Retain source field paths for the reported amounts and flag missing, unsupported, or failed filings in coverage.
4. Write the original XML and source metadata to Lakehouse **Files**. Publish the financial outputs as Delta tables in Lakehouse **Tables**. The existing local outputs map to the Fabric datasets below.

## 4. Publish and operate the Lakehouse datasets

| Local output | Fabric dataset | What it contains |
| --- | --- | --- |
| `financials.csv` | Financial summary | One selected reporting filing per EIN and fiscal period, with revenue, expenses, balance sheet, financial trends, and the source filing ID. Retain other versions in filing detail. |
| `filing_amounts.csv` | Filing detail | Reported line items with EIN, fiscal period, IRS filing ID, source XML field path, and amount. |
| `coverage.csv` | Filing coverage | Coverage by requested EIN and tax year, with loaded, missing, unsupported, and failed filings. Include roster exceptions in the reconciliation. |

Run an initial backfill and reconcile the roster, matched filings, and published records. Then schedule a Fabric pipeline to invoke the same notebook on the agreed cadence. Refresh the relevant IRS indexes and process newly seen filing IDs, including late or amended returns for prior periods. Keep earlier versions and apply the agreed reporting selection rule. Record run status, counts, and exceptions and provide a way to retry failed work without creating duplicates.

The sample download and parsing were verified outside Fabric. This story delivers the Fabric notebook integration, full-roster validation, Delta table publication, and scheduled refresh.

## Acceptance criteria

- The Fabric notebook processes the full approved roster for the agreed tax years and accounts for each EIN and year, including missing or unsupported filings and processing failures.
- The notebook reproduces the reference sample totals, and the business owner approves the remaining workbook fields and calculations.
- Original XML is retained in Lakehouse **Files**. Analysts can query the financial summary, filing detail, and coverage tables using a Fabric notebook or the SQL analytics endpoint and trace figures to their source.
- Rerunning the notebook adds no duplicates. A late or amended filing updates the appropriate reporting period while preserving prior filing versions.
- The first scheduled run is verified. The data engineer documents where to find the notebook, tables, and run results and how to reconcile coverage and retry a failed run.
