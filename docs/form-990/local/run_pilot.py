"""Match an NPA roster to IRS e-file returns and export local CSVs."""

import argparse
import csv
import re
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from xml.etree import ElementTree as ET
from zipfile import ZipFile

from irs_archives import ArchiveReader, IRS_DOWNLOADS, IRS_XML, archive_links, download, read_member


SUMMARY_FIELDS = {
    "total_revenue": "CYTotalRevenueAmt",
    "program_service_revenue": "CYProgramServiceRevenueAmt",
    "contributions_and_grants": "CYContributionsGrantsAmt",
    "government_grants": "GovernmentGrantsAmt",
    "investment_income": "InvestmentIncomeGrp/TotalRevenueColumnAmt",
    "other_revenue": "CYOtherRevenueAmt",
    "total_expenses": "CYTotalExpensesAmt",
    "program_service_expenses": "TotalFunctionalExpensesGrp/ProgramServicesAmt",
    "administration_expenses": "TotalFunctionalExpensesGrp/ManagementAndGeneralAmt",
    "fundraising_expenses": "TotalFunctionalExpensesGrp/FundraisingAmt",
    "accounting_fees": "FeesForServicesAccountingGrp/TotalAmt",
    "depreciation": "DepreciationDepletionGrp/TotalAmt",
    "net_gain_loss": "CYRevenuesLessExpensesAmt",
    "prior_year_revenue_reported": "PYTotalRevenueAmt",
}

BALANCE_FIELDS = {
    "cash_non_interest_bearing": "CashNonInterestBearingGrp",
    "savings_and_temp_cash_investments": "SavingsAndTempCashInvstGrp",
    "accounts_receivable": "AccountsReceivableGrp",
    "pledges_and_grants_receivable": "PledgesAndGrantsReceivableGrp",
    "prepaid_and_deferred_charges": "PrepaidExpensesDefrdChargesGrp",
    "total_assets": "TotalAssetsGrp",
    "accounts_payable_and_accruals": "AccountsPayableAccrExpnssGrp",
    "total_liabilities": "TotalLiabilitiesGrp",
    "total_net_assets": "TotalNetAssetsFundBalanceGrp",
}


def normalize_ein(value):
    digits = value.strip().replace("-", "")
    if not re.fullmatch(r"[0-9]{9}", digits):
        raise ValueError(f"Expected a nine-digit EIN, got {value!r}")
    return digits


def read_roster(path):
    roster = {}
    with path.open(encoding="utf-8-sig", newline="") as source:
        rows = csv.DictReader(source)
        if not {"Tax ID", "Account Name"}.issubset(rows.fieldnames or []):
            raise ValueError("Roster must have Tax ID and Account Name columns")
        for row in rows:
            ein = normalize_ein(row["Tax ID"] or "")
            roster.setdefault(ein, (row["Account Name"] or "").strip())
    if not roster:
        raise ValueError("The roster contains no EINs")
    return roster


def read_index(path, index_year, roster, years):
    with path.open(encoding="utf-8-sig", newline="") as source:
        for row in csv.DictReader(source):
            ein = row["EIN"].strip()
            period = row["TAX_PERIOD"].strip()
            if ein not in roster or not re.fullmatch(r"\d{6}", period):
                continue
            if int(period[:4]) not in years:
                continue
            object_id = row["OBJECT_ID"].strip()
            if not object_id.isascii() or not object_id.isdecimal():
                continue
            yield {
                "ein": ein,
                "account_name": roster[ein],
                "tax_period": period,
                "form": row["RETURN_TYPE"].strip(),
                "index_year": index_year,
                "object_id": object_id,
                "batch": row.get("XML_BATCH_ID", "").strip(),
            }


def extract_archive(url, pending, raw_directory):
    archive_members = {f"{object_id}_public.xml": object_id for object_id in pending}
    found = {}
    with ArchiveReader(url) as reader, ZipFile(reader) as archive:
        for entry in archive.infolist():
            object_id = archive_members.get(Path(entry.filename).name)
            if object_id is None:
                continue
            output = raw_directory / f"{object_id}.xml"
            output.write_bytes(read_member(archive, reader, entry))
            found[object_id] = url
    return found


def retrieve_filings(filings, cache, *, refresh_catalog=False):
    raw_directory = cache / "xml"
    raw_directory.mkdir(parents=True, exist_ok=True)
    sources = {}
    pending = defaultdict(set)
    older_indexes = defaultdict(set)
    for filing in filings.values():
        object_id = filing["object_id"]
        if filing["form"] != "990":
            continue
        receipt = raw_directory / f"{object_id}.source"
        if (raw_directory / f"{object_id}.xml").is_file() and receipt.is_file():
            sources[object_id] = receipt.read_text(encoding="utf-8")
            continue
        year, batch = filing["index_year"], filing["batch"]
        if batch:
            if not re.fullmatch(r"[A-Za-z0-9_-]+", batch):
                raise ValueError(f"Unexpected IRS batch name: {batch!r}")
            pending[f"{IRS_XML}/{year}/{batch}.zip"].add(object_id)
        else:
            older_indexes[year].add(object_id)

    if older_indexes:
        downloads_page = cache / "irs-downloads.html"
        download(IRS_DOWNLOADS, downloads_page, refresh=refresh_catalog)
        page = downloads_page.read_text(encoding="utf-8")
        for year, ids in older_indexes.items():
            for url in archive_links(page, year):
                pending[url].update(ids)

    # Older indexes lack a batch ID. Scan archive directories, then stop once
    # the requested returns have all been located.
    unresolved = set().union(*pending.values())
    for url, object_ids in pending.items():
        search = object_ids & unresolved
        if not search:
            continue
        for object_id, source in extract_archive(url, search, raw_directory).items():
            (raw_directory / f"{object_id}.source").write_text(source, encoding="utf-8")
            sources[object_id] = source
            unresolved.discard(object_id)
    return sources


def integer_at(form, path):
    element = form.find(path)
    return int(element.text) if element is not None and element.text is not None else None


def ratio(numerator, denominator):
    if numerator is None or denominator in (None, 0):
        return None
    return round(numerator * 100 / denominator, 4)


def parse_return(filing, path, archive_url):
    root = ET.parse(path).getroot()
    for element in root.iter():
        element.tag = element.tag.rsplit("}", 1)[-1]
    header = root.find("ReturnHeader")
    form = root.find("ReturnData/IRS990")
    if header is None or form is None:
        raise ValueError(f"IRS object {filing['object_id']} does not contain Form 990")
    ein = header.findtext("Filer/EIN")
    period_end = header.findtext("TaxPeriodEndDt", "")
    if ein != filing["ein"] or period_end[:7].replace("-", "") != filing["tax_period"]:
        raise ValueError(f"IRS object {filing['object_id']} disagrees with its index")

    info = {key: value for key, value in filing.items() if key != "batch"}
    info.update(
        tax_period_start=header.findtext("TaxPeriodBeginDt"),
        tax_period_end=period_end,
        amended=header.find("AmendedReturnInd") is not None
        and header.findtext("AmendedReturnInd", "").lower() in {"x", "1", "true"},
        irs_archive_url=archive_url,
    )
    values = {name: integer_at(form, tag) for name, tag in SUMMARY_FIELDS.items()}
    for name, group in BALANCE_FIELDS.items():
        opening = integer_at(form, f"{group}/BOYAmt")
        closing = integer_at(form, f"{group}/EOYAmt")
        values[f"{name}_opening"] = opening
        values[f"{name}_closing"] = closing
        values[f"{name}_change"] = closing - opening if None not in (opening, closing) else None

    revenue, prior = values["total_revenue"], values["prior_year_revenue_reported"]
    values["revenue_change_pct"] = ratio(revenue - prior, prior) if None not in (revenue, prior) else None
    values["net_gain_loss_pct_of_expenses"] = ratio(values["net_gain_loss"], values["total_expenses"])
    values["program_service_pct_of_revenue"] = ratio(values["program_service_revenue"], revenue)
    values["government_grants_pct_of_revenue"] = ratio(values["government_grants"], revenue)
    values["investment_income_pct_of_revenue"] = ratio(values["investment_income"], revenue)
    for category in ("program_service", "administration", "fundraising"):
        values[f"{category}_pct_of_expenses"] = ratio(values[f"{category}_expenses"], values["total_expenses"])

    # Retain every reported numeric amount by XML path. List positions keep
    # repeated groups distinct without exposing unrelated filing text.
    amounts = []

    def collect(element, parent_path):
        counts = Counter(child.tag for child in element)
        positions = Counter()
        for child in element:
            positions[child.tag] += 1
            label = child.tag
            if counts[label] > 1:
                label = f"{label}[{positions[label]}]"
            path = f"{parent_path}/{label}"
            if child.tag.endswith("Amt") and child.text and re.fullmatch(r"-?\d+", child.text):
                amounts.append({
                    "ein": filing["ein"],
                    "tax_period": filing["tax_period"],
                    "object_id": filing["object_id"],
                    "xml_path": path,
                    "amount": int(child.text),
                })
            collect(child, path)

    collect(form, "IRS990")
    return info | values, amounts


def write_csv(path, rows, fields):
    temporary = path.with_suffix(".csv.partial")
    with temporary.open("w", encoding="utf-8-sig", newline="") as destination:
        writer = csv.DictWriter(destination, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    temporary.replace(path)


def year_range(value):
    match = re.fullmatch(r"(20\d\d)(?:-(20\d\d))?", value)
    if not match:
        raise argparse.ArgumentTypeError("Use YYYY or YYYY-YYYY")
    first = int(match[1])
    last = int(match[2] or match[1])
    if first > last:
        raise argparse.ArgumentTypeError("Start year must be before or equal to end year")
    return range(first, last + 1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--roster", required=True, type=Path)
    parser.add_argument("--tax-years", required=True, type=year_range)
    parser.add_argument("--index-years", required=True, type=year_range)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--cache", required=True, type=Path)
    parser.add_argument("--refresh-indexes", action="store_true", help="Fetch current copies of the selected IRS indexes")
    args = parser.parse_args()
    roster = read_roster(args.roster)
    filings = {}

    def index_for(year):
        path = args.cache / f"index_{year}.csv"
        download(f"{IRS_XML}/{year}/index_{year}.csv", path, refresh=args.refresh_indexes)
        return list(read_index(path, year, roster, args.tax_years))

    with ThreadPoolExecutor(max_workers=4) as pool:
        for index_rows in pool.map(index_for, args.index_years):
            for filing in index_rows:
                filings[filing["object_id"]] = filing

    sources = retrieve_filings(filings, args.cache, refresh_catalog=args.refresh_indexes)
    summary, amounts = [], []
    coverage = defaultdict(Counter)
    for object_id, filing in sorted(filings.items(), key=lambda item: (
        item[1]["ein"], item[1]["tax_period"], item[0]
    )):
        counts = coverage[(filing["ein"], int(filing["tax_period"][:4]))]
        counts["indexed"] += 1
        if filing["form"] != "990":
            counts["unsupported"] += 1
        elif object_id not in sources:
            counts["xml_missing"] += 1
        else:
            record, detail = parse_return(
                filing, args.cache / "xml" / f"{object_id}.xml", sources[object_id]
            )
            summary.append(record)
            amounts.extend(detail)
            counts["loaded"] += 1

    periods = Counter((row["ein"], row["tax_period"]) for row in summary)
    for row in summary:
        row["filings_for_same_period"] = periods[row["ein"], row["tax_period"]]

    status_rows = [
        {
            "ein": ein,
            "account_name": name,
            "tax_year_ending": year,
            **{key: coverage[(ein, year)][key]
               for key in ("indexed", "unsupported", "xml_missing", "loaded")},
        }
        for ein, name in sorted(roster.items())
        for year in args.tax_years
    ]
    args.output.mkdir(parents=True, exist_ok=True)
    fields = [
        "ein", "account_name", "tax_period", "form", "index_year", "object_id",
        "tax_period_start", "tax_period_end", "amended", "irs_archive_url",
        *SUMMARY_FIELDS,
        *(f"{name}_{suffix}" for name in BALANCE_FIELDS for suffix in ("opening", "closing", "change")),
        "revenue_change_pct", "net_gain_loss_pct_of_expenses", "program_service_pct_of_revenue",
        "government_grants_pct_of_revenue", "investment_income_pct_of_revenue",
        "program_service_pct_of_expenses", "administration_pct_of_expenses",
        "fundraising_pct_of_expenses", "filings_for_same_period",
    ]
    write_csv(args.output / "financials.csv", summary, fields)
    write_csv(args.output / "filing_amounts.csv", amounts, ["ein", "tax_period", "object_id", "xml_path", "amount"])
    write_csv(args.output / "coverage.csv", status_rows, list(status_rows[0]))
    print(f"Loaded {len(summary)} Form 990 returns and {len(amounts)} numeric line items for {len(roster)} requested EINs.")
    print("Coverage gaps:", sum(row["loaded"] == 0 for row in status_rows), "EIN-years with no loaded return.")
    print("Output:", args.output)


if __name__ == "__main__":
    main()
