# Run Form 990 in Fabric

**Import one notebook. Attach one Lakehouse. Upload one roster CSV.**

1. In your Fabric workspace, import [Form_990_Fabric.ipynb](Form_990_Fabric.ipynb) as a PySpark notebook. Open it and attach the destination Lakehouse as the **default Lakehouse**.
2. In that Lakehouse, create the folders **Files → form-990 → input**. Upload your approved active producing NPA roster as `roster.csv`. The CSV must have **Account Name** and **Tax ID** headers. Keep Tax IDs as text to preserve leading zeros. Each Tax ID must have nine digits, with or without a hyphen.
3. Run the notebook's four code cells from top to bottom.

| Cell | Purpose |
| --- | --- |
| 1. Install dependency | Installs `inflate64` to handle older IRS ZIP archives. Run it at the beginning of the interactive session. |
| 2. Settings | Set the tax years to retrieve. The initial value looks up 2024. You can enter a range such as `2020-2024`. Leave the IRS index years blank to search from the first requested tax year through the current UTC year. |
| 3. Load the Python functions | Defines the IRS download, ZIP reading, XML parsing, and export functions. |
| 4. Run the download and write the results | Processes the roster and prints the result counts and the paths of the files it wrote. |

The Python code is included in the notebook. The IRS files are downloaded during the run. The approved roster CSV is the only file to upload to the Lakehouse.

## Check the results

Open **Lakehouse → Files → form-990 → output**.

- `coverage.csv` shows matches and gaps for each EIN and requested year. Check it first.
- `financials.csv` contains one row per loaded standard Form 990 filing.
- `filing_amounts.csv` contains extracted numeric line items and their XML field paths.

The notebook keeps the downloaded XML in **Files → form-990 → cache → xml**. The three CSVs reflect the roster and year range from the latest successful run. Set `refresh_indexes = True` in Cell 2 when you want to check for newer and amended filings using fresh IRS indexes. The notebook writes CSVs to **Files**. The Delta tables and scheduled Fabric refresh are follow-on work.

The planning documents and earlier command-line workflow are in [docs/form-990](../docs/form-990).
