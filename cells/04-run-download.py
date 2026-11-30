def public_days(start, end):
    while start <= end:
        yield start, start
        start += timedelta(days=1)


def ingest():
    key = sam_api_key.strip()
    if not key:
        raise ValueError("Enter the SAM.gov key in sam_api_key in the second code cell.")
    if not LAKEHOUSE_FILES.is_dir():
        raise RuntimeError("Attach the destination Lakehouse as this notebook's default Lakehouse.")

    start_value = (signed_from or "").strip()
    end_value = (signed_to or "").strip()
    if bool(start_value) != bool(end_value):
        raise ValueError("Supply both signed dates for a backfill or leave both blank for refresh.")

    request_limit = int(max_api_requests)
    if request_limit < 1:
        raise ValueError("Set max_api_requests to at least 1 in the first code cell.")

    now = datetime.now(timezone.utc)
    root = LAKEHOUSE_FILES / "raw/sam/contract-awards"
    run = (
        root / f"ingested_date={now:%Y-%m-%d}"
        / f"run={now:%Y%m%dT%H%M%SZ}-{uuid4().hex[:12]}" / "source=json_search"
    )

    cursor = None
    if start_value:
        start = date.fromisoformat(start_value)
        end = date.fromisoformat(end_value)
        if start > end:
            raise ValueError("signed_from must be on or before signed_to.")
        date_filter = "dateSigned"
        windows = signed_months(start, end)
    else:
        end = now.date() - timedelta(days=1)
        cursor = root / "_checkpoints/json_search/_PUBLIC_DELTA_STATE.json"
        if cursor.is_file():
            saved = json.loads(cursor.read_text(encoding="utf-8"))
            start = date.fromisoformat(saved["next_date"])
        else:
            start = end
            write_json_file(cursor, {"next_date": str(start)})
        next_date = start
        date_filter = "publicDeltaDate"
        windows = public_days(start, end)
        if start > end:
            print(f"Public updates are caught up through {end} UTC.")

    status = "complete"
    with requests.Session() as session:
        client = SamSearch(session, key, request_limit, date_filter)
        try:
            for low, high in windows:
                pending = deque((kind, low, high) for kind in ("Award", "IDV"))
                while pending:
                    kind, window_start, window_end = pending.popleft()
                    pending.extend(land_page(client, root, run, kind, window_start, window_end))
                if cursor is not None:
                    next_date = high + timedelta(days=1)
                    write_json_file(cursor, {"next_date": str(next_date)})
        except LoadPaused as paused:
            status = "paused"
            print(paused)

    receipt = {
        "status": status,
        "date_filter": date_filter,
        "ingested_utc": now.isoformat(),
        "api_requests": request_limit - client.remaining,
    }
    if cursor is None:
        receipt.update(signed_from=str(start), signed_to=str(end))
    else:
        receipt.update(
            delta_from=str(start) if start <= end else None,
            delta_to=str(end),
            next_unfinished_date=str(next_date),
        )

    write_json_file(run / "_RUN.json", receipt)
    if status == "complete":
        write_json_file(run / "_SUCCESS.json", receipt)
    print(f"Run {status}. Lakehouse folder: Files/{run.relative_to(LAKEHOUSE_FILES).as_posix()}")


ingest()
