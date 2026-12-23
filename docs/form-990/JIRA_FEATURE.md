# Automate Form 990 reporting for active producing NPAs

## Feature description

Automate the collection and reporting of public IRS Form 990 filings for active producing nonprofit agencies (NPAs). A Microsoft Fabric notebook will match EINs from the approved roster to IRS filings, backfill the agreed tax years, and pick up newly published or amended returns on a schedule.

Publish revenue and expense figures, balance sheet data, financial trends, and filing coverage in the Fabric Lakehouse. Analysts will be able to compare organizations and tax periods in one place, see which filings are missing, and trace each reported figure to its original IRS return.

## Feature outcomes

- Backfill the agreed tax periods for the approved NPA roster and report coverage by EIN and tax year.
- Make financial summaries, filing details, and coverage available as queryable Lakehouse tables.
- Verify a scheduled refresh that picks up newly published, late, and amended returns and preserves the original filings for audit.

## Related story

[Build a Fabric notebook for IRS Form 990 reporting](JIRA_REQUIREMENT.md)
