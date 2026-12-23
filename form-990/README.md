# Run Form 990 in Fabric

For a first run, use the [sample roster.csv](roster.csv) for Able Force and the [Form 990 notebook](Form_990_Fabric.ipynb). If the notebook is already open in Fabric, continue in that notebook.

## Run the sample

1. Open your Form 990 notebook. If you haven’t imported it yet, import [Form_990_Fabric.ipynb](Form_990_Fabric.ipynb) as a PySpark notebook. Attach the destination Lakehouse and pin it as the **default Lakehouse**.
2. Open [roster.csv](roster.csv) in GitHub and select **Download raw file**. Keep the name `roster.csv`. In the default Lakehouse, create **Files → form-990 → input** and upload the CSV there. The path must be **`Files/form-990/input/roster.csv`**.
3. Leave `tax_years = "2024"` for the sample. If the first three code cells have already run in this session, rerun **the last code cell**. For a new notebook session, run all four code cells in order.

| Code cell | What it does |
| --- | --- |
| 1. Install dependency | Installs the package needed to read some older IRS ZIP archives. |
| 2. Settings | Starts with tax year 2024. Leave IRS index years blank for the normal search. |
| 3. Load Python functions | Loads the download and parsing code already included in the notebook. |
| 4. Run | Reads the roster, downloads the IRS filings, and writes the results. |

## Find the results

Refresh the Lakehouse explorer and open **Files → form-990 → output**. The notebook creates these files. The linked sample copies are available for comparison.

| Output | What to check |
| --- | --- |
| [coverage.csv](../docs/form-990/sample-output/coverage.csv) | The 2024 sample has one matching filing and one loaded record. |
| [financials.csv](../docs/form-990/sample-output/financials.csv) | The sample reports total revenue of $2,470,930. |
| [filing_amounts.csv](../docs/form-990/sample-output/filing_amounts.csv) | Contains 129 extracted amounts and their XML field paths for the sample filing. |

The notebook stores downloaded XML under **Files → form-990 → cache → xml**.

## Run the full roster

Use the approved roster with the headers `Tax ID` and `Account Name`. Keep Tax IDs as text to preserve leading zeros. Save that CSV at the same Lakehouse input path and set the tax years in Cell 2. Use `refresh_indexes = True` when checking for new or amended IRS filings. The CSV outputs reflect the roster and tax-year selection of the most recent completed run.

If Cell 4 reports `FileNotFoundError`, check the filename, folder path, and default Lakehouse. The [planning notes and command-line files](../docs/form-990) are reference material. The Fabric workflow uses the notebook and one roster upload.
