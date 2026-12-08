# Automate Form 990 downloads locally

The Python job matches roster EINs to public IRS e-file indexes, retrieves the selected ZIP members, and exports financial and filing coverage CSVs. The IRS downloads do not require an account or API key.

## First run

Use Python 3.10 or later. Install the dependency into the environment that will run the job.

```sh
python -m pip install -r requirements.txt
```

Save a private roster export with `Tax ID` and `Account Name` headers in `local/roster.csv`, or supply an absolute path outside the repository. The job accepts nine-digit EINs with or without a hyphen. Keep internal rosters, filing caches and results outside the public repository. Duplicate EINs are looked up once. All matched filings are tracked by IRS object ID.

Example backfill using a tax-period range and the IRS index publication years needed for that range:

```sh
python run_pilot.py --roster local/roster.csv --tax-years 2020-2024 --index-years 2021-2026 --cache cache --output output --refresh-indexes
```

The tax year is the year in which the filing period ends. An older tax period can appear in a later IRS index. Choose index years that cover late filings.

## Schedule an update

After the first run passes reconciliation, schedule the same command on an authorized workstation. On Windows, create a Task Scheduler task with a weekly trigger. Set **Program/script** to the full path to the Python interpreter where the dependency is installed. Set **Start in** to this folder and **Add arguments** to the arguments from the example beginning with `run_pilot.py`. Use absolute paths for the roster, cache, and output if they live elsewhere. Choose **Do not start a new instance** if the job is already running.

Keep the same cache for each run. Use `--refresh-indexes` when checking for new or amended filings. The job re-reads the current indexes and reuses XML already retrieved for the same IRS object ID. Include the current index year when the schedule rolls into a new year. Run the task manually once before enabling the trigger to verify the scheduled account can read the roster, reach the IRS hosts, and write to the selected paths.

## Check results

| Output | Contents |
| --- | --- |
| `financials.csv` | One row per standard Form 990 XML filing, with tax period, revenue and expenses, selected balance-sheet amounts and trends. |
| `filing_amounts.csv` | Reported numeric amounts from the main Form 990, with their XML field paths. |
| `coverage.csv` | Counts of indexed, loaded, unsupported and missing XML filings by EIN and tax year. |

Blank amounts are absent or unavailable. Other form types, including Form 990-EZ and 990-PF, appear in coverage as unsupported. Original and amended returns remain in separate rows. Review periods with multiple filings before rolling up results. The job uses IRS byte ranges when reading archives, which avoids downloading whole ZIPs. The dependency supports older IRS archives compressed with Deflate64.

For the later Fabric move, keep the parser and filing identity, land source XML in Lakehouse Files, and merge the reporting tables by IRS object ID. Validate the local output with the roster and reporting example before enabling a Fabric schedule.

[IRS Form 990 series downloads](https://www.irs.gov/charities-non-profits/form-990-series-downloads)
