import argparse
import csv
import gzip
import io
import json
import os
import sys
import time
from urllib.parse import urlencode

import requests


DEFAULT_INDEX_BASE = "https://index.commoncrawl.org"
DEFAULT_DATA_BASE = "https://data.commoncrawl.org"
DEFAULT_FIELDS = [
    "url", "urlkey", "timestamp", "status", "mime", "languages",
    "filename", "offset", "length", "digest",
]
DEFAULT_RETRY_STATUSES = {429, 500, 502, 503, 504}
ATHENA_ALIAS_FIELDS = {
    "url": ["url"],
    "urlkey": ["urlkey", "url_surtkey"],
    "timestamp": ["timestamp", "fetch_time", "crawl_timestamp"],
    "status": ["status", "fetch_status", "status_code", "http_status_code"],
    "mime": ["mime", "content_mime_type", "mime_detected", "mime_type"],
    "languages": ["languages", "content_languages", "language"],
    "filename": ["filename", "warc_filename"],
    "offset": ["offset", "warc_record_offset", "warc_offset"],
    "length": ["length", "warc_record_length"],
    "digest": ["digest", "content_digest", "warc_payload_digest"],
}

try:
    import boto3
    from botocore.config import Config as BotoConfig
    from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
except Exception:  # optional dependency
    boto3 = None
    BotoConfig = None
    BotoCoreError = ClientError = NoCredentialsError = Exception


def warn(msg: str):
    print(f"[!] {msg}", file=sys.stderr)


def info(msg: str):
    print(msg, file=sys.stderr)


def split_stem_ext(base: str) -> tuple[str, str]:
    for suffix in (".warc.gz", ".wat.gz", ".wet.gz"):
        if base.endswith(suffix):
            return base[:-len(suffix)], suffix
    root, ext = os.path.splitext(base)
    return root, ext


def apply_filename_pattern(pattern: str, orig: str, file_type: str) -> str:
    base = os.path.basename(orig)
    dir_path = os.path.dirname(orig)
    stem, ext = split_stem_ext(base)
    return pattern.format(
        orig=orig,
        dir=dir_path,
        base=base,
        stem=stem,
        ext=ext,
        file_type=file_type,
    )


def transform_filename_for_type(orig: str, file_type: str) -> str:
    if file_type in ("auto", "warc"):
        return orig
    out = orig
    if "/warc/" in out:
        out = out.replace("/warc/", f"/{file_type}/")
    if out.endswith(".warc.gz"):
        out = out[:-8] + f".{file_type}.gz"
    return out


def resolve_filename(row: dict, file_type: str, filename_pattern: str | None) -> str:
    orig = row.get("filename")
    if not orig:
        raise ValueError("Row missing filename")
    if filename_pattern:
        return apply_filename_pattern(filename_pattern, orig, file_type)
    return transform_filename_for_type(orig, file_type)


def build_index_url(
    crawl: str,
    url_pattern: str,
    match_type: str,
    filters: list[str],
    from_yyyymmdd: str | None,
    to_yyyymmdd: str | None,
    index_base: str,
    server_limit: int | None,
    page: int | None,
    page_size: int | None,
) -> str:
    params = {
        "url": url_pattern,
        "matchType": match_type,
        "output": "json",
    }
    if from_yyyymmdd:
        params["from"] = from_yyyymmdd
    if to_yyyymmdd:
        params["to"] = to_yyyymmdd
    if server_limit:
        params["limit"] = str(server_limit)
    if page is not None:
        params["page"] = str(page)
    if page_size is not None:
        params["pageSize"] = str(page_size)

    # filters can be repeated: &filter=status:200&filter=mime:text/html
    # requests can handle list values if we build query manually
    query_parts = []
    for k, v in params.items():
        query_parts.append((k, v))
    for f in filters:
        query_parts.append(("filter", f))

    return f"{index_base.rstrip('/')}/{crawl}-index?{urlencode(query_parts)}"


def make_session(user_agent: str | None):
    sess = requests.Session()
    if user_agent:
        sess.headers.update({"User-Agent": user_agent})
    return sess


def request_with_retries(
    session: requests.Session,
    method: str,
    url: str,
    *,
    headers: dict | None = None,
    stream: bool = False,
    timeout: float = 60.0,
    retries: int = 2,
    backoff: float = 1.0,
    retry_statuses: set[int] | None = None,
):
    retry_statuses = retry_statuses or DEFAULT_RETRY_STATUSES
    last_err = None
    for attempt in range(retries + 1):
        try:
            resp = session.request(
                method, url, headers=headers, stream=stream, timeout=timeout
            )
            if resp.status_code in retry_statuses:
                resp.close()
                raise requests.HTTPError(
                    f"HTTP {resp.status_code} for {url}", response=resp
                )
            resp.raise_for_status()
            return resp
        except requests.HTTPError as e:
            status = e.response.status_code if e.response is not None else None
            if status not in retry_statuses or attempt >= retries:
                raise
            last_err = e
        except requests.RequestException as e:
            last_err = e
        if attempt < retries:
            time.sleep(backoff * (2 ** attempt))
    if last_err:
        raise last_err
    raise RuntimeError("request_with_retries failed without exception")


def make_boto3_session(profile: str | None):
    if boto3 is None:
        raise RuntimeError("boto3 is required. Install with: pip install boto3")
    return boto3.session.Session(profile_name=profile) if profile else boto3.session.Session()


def normalize_index_row(row: dict) -> dict:
    out = dict(row)
    for canonical, aliases in ATHENA_ALIAS_FIELDS.items():
        if out.get(canonical) not in (None, ""):
            continue
        for alias in aliases:
            v = row.get(alias)
            if v not in (None, ""):
                out[canonical] = v
                break
    return out


def read_athena_query(args) -> str:
    if args.athena_query and args.athena_query_file:
        raise ValueError("Use either --athena-query or --athena-query-file, not both.")
    if args.athena_query:
        return args.athena_query
    if args.athena_query_file:
        with open(args.athena_query_file, "r", encoding="utf-8") as f:
            return f.read()
    raise ValueError("Athena mode requires --athena-query or --athena-query-file.")


def start_athena_query(
    client,
    query: str,
    database: str | None,
    output_location: str,
    workgroup: str | None,
) -> str:
    kwargs = {
        "QueryString": query,
        "ResultConfiguration": {"OutputLocation": output_location},
    }
    if database:
        kwargs["QueryExecutionContext"] = {"Database": database}
    if workgroup:
        kwargs["WorkGroup"] = workgroup
    resp = client.start_query_execution(**kwargs)
    return resp["QueryExecutionId"]


def wait_for_athena_query(
    client,
    query_execution_id: str,
    poll_seconds: float,
    max_wait_seconds: float,
):
    start = time.time()
    while True:
        resp = client.get_query_execution(QueryExecutionId=query_execution_id)
        status_info = resp.get("QueryExecution", {}).get("Status", {})
        state = status_info.get("State")
        if state == "SUCCEEDED":
            return
        if state in ("FAILED", "CANCELLED"):
            reason = status_info.get("StateChangeReason", "")
            raise RuntimeError(f"Athena query {state.lower()}: {reason}")
        if time.time() - start > max_wait_seconds:
            raise TimeoutError(f"Athena query timed out after {max_wait_seconds:.0f}s")
        time.sleep(max(0.2, poll_seconds))


def iter_athena_results(client, query_execution_id: str, limit: int | None):
    next_token = None
    yielded = 0
    skipped_header = False

    while True:
        kwargs = {"QueryExecutionId": query_execution_id, "MaxResults": 1000}
        if next_token:
            kwargs["NextToken"] = next_token
        resp = client.get_query_results(**kwargs)

        result_set = resp.get("ResultSet", {})
        col_info = result_set.get("ResultSetMetadata", {}).get("ColumnInfo", [])
        columns = [c.get("Name", "") for c in col_info]

        for row in result_set.get("Rows", []):
            data = row.get("Data", [])
            values = [item.get("VarCharValue", "") for item in data]
            if len(values) < len(columns):
                values.extend([""] * (len(columns) - len(values)))
            result_row = {columns[i]: values[i] for i in range(len(columns))}

            # Athena includes a header row as the first result row.
            if not skipped_header and columns and all(result_row.get(c, "") == c for c in columns):
                skipped_header = True
                continue
            skipped_header = True

            yield result_row
            yielded += 1
            if limit is not None and yielded >= limit:
                return

        next_token = resp.get("NextToken")
        if not next_token:
            break


def stream_cdx(
    index_url: str,
    limit: int | None,
    session: requests.Session,
    timeout: float,
    retries: int,
    backoff: float,
    retry_statuses: set[int] | None,
    sleep_s: float = 0.0,
):
    """
    Streams JSONL from Common Crawl index and yields dict rows.
    """
    with request_with_retries(
        session,
        "GET",
        index_url,
        stream=True,
        timeout=timeout,
        retries=retries,
        backoff=backoff,
        retry_statuses=retry_statuses,
    ) as r:
        count = 0
        for line in r.iter_lines(decode_unicode=True):
            if not line:
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            yield row
            count += 1
            if sleep_s > 0:
                time.sleep(sleep_s)
            if limit and count >= limit:
                break

def extract_host_from_pattern(pattern: str) -> str | None:
    p = pattern.strip()
    if "://" in p:
        p = p.split("://", 1)[1]
    p = p.lstrip("*")
    if p.startswith("://"):
        p = p[3:]
    p = p.lstrip("/")
    for sep in ("/", "*", "?", "#"):
        idx = p.find(sep)
        if idx != -1:
            p = p[:idx]
            break
    return p or None


def wildcard_to_prefix(pattern: str) -> str | None:
    if "*" not in pattern:
        return None
    if pattern.startswith("*://"):
        return None
    star = pattern.find("*")
    if star <= 0:
        return None
    prefix = pattern[:star]
    if "://" not in prefix:
        return None
    if not prefix.endswith("/") and "/" in prefix:
        prefix = prefix.rsplit("/", 1)[0] + "/"
    return prefix


def derive_fallbacks(pattern: str) -> list[tuple[str, str]]:
    fallbacks = []
    prefix = wildcard_to_prefix(pattern)
    if prefix:
        fallbacks.append(("prefix", prefix))
    host = extract_host_from_pattern(pattern)
    if host:
        fallbacks.append(("domain", host))
    return fallbacks


def iter_cdx_with_fallback(
    *,
    crawl: str,
    url_pattern: str,
    match_type: str,
    filters: list[str],
    from_yyyymmdd: str | None,
    to_yyyymmdd: str | None,
    index_base: str,
    server_limit: int | None,
    page: int | None,
    page_size: int | None,
    session: requests.Session,
    timeout: float,
    retries: int,
    backoff: float,
    retry_statuses: set[int] | None,
    sleep_s: float,
    limit: int | None,
    allow_fallback: bool,
    log_prefix: str | None,
    meta: dict,
):
    index_url = build_index_url(
        crawl=crawl,
        url_pattern=url_pattern,
        match_type=match_type,
        filters=filters,
        from_yyyymmdd=from_yyyymmdd,
        to_yyyymmdd=to_yyyymmdd,
        index_base=index_base,
        server_limit=server_limit,
        page=page,
        page_size=page_size,
    )
    meta["index_url"] = index_url
    meta["match_type"] = match_type
    meta["url_pattern"] = url_pattern
    meta["fallback_used"] = False

    if log_prefix:
        info(f"{log_prefix}{index_url}")

    try:
        for row in stream_cdx(
            index_url,
            limit=limit,
            session=session,
            timeout=timeout,
            retries=retries,
            backoff=backoff,
            retry_statuses=retry_statuses,
            sleep_s=sleep_s,
        ):
            yield row
        return
    except requests.HTTPError as e:
        status = e.response.status_code if e.response is not None else None
        if allow_fallback and status == 400 and match_type == "wildcard":
            fallbacks = derive_fallbacks(url_pattern)
            if not fallbacks:
                raise
            for fb_match, fb_pattern in fallbacks:
                fb_url = build_index_url(
                    crawl=crawl,
                    url_pattern=fb_pattern,
                    match_type=fb_match,
                    filters=filters,
                    from_yyyymmdd=from_yyyymmdd,
                    to_yyyymmdd=to_yyyymmdd,
                    index_base=index_base,
                    server_limit=server_limit,
                    page=page,
                    page_size=page_size,
                )
                info(f"[~] Wildcard 400. Fallback to matchType={fb_match} url={fb_pattern}")
                meta["index_url"] = fb_url
                meta["match_type"] = fb_match
                meta["url_pattern"] = fb_pattern
                meta["fallback_used"] = True
                if log_prefix:
                    info(f"{log_prefix}{fb_url}")
                try:
                    for row in stream_cdx(
                        fb_url,
                        limit=limit,
                        session=session,
                        timeout=timeout,
                        retries=retries,
                        backoff=backoff,
                        retry_statuses=retry_statuses,
                        sleep_s=sleep_s,
                    ):
                        yield row
                    return
                except requests.HTTPError as e2:
                    status2 = e2.response.status_code if e2.response is not None else None
                    if status2 != 400:
                        raise
            raise
        raise


def load_checkpoint(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def save_checkpoint(path: str, state: dict):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def write_jsonl(path: str, rows: list[dict]):
    with open(path, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")


def write_csv(path: str, rows: list[dict], fieldnames: list[str]):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in fieldnames})


class OutputWriters:
    def __init__(self, jsonl_f, csv_f, writer):
        self.jsonl_f = jsonl_f
        self.csv_f = csv_f
        self.writer = writer

    def __enter__(self):
        return self.jsonl_f, self.csv_f, self.writer

    def __exit__(self, exc_type, exc, tb):
        try:
            self.jsonl_f.close()
        finally:
            self.csv_f.close()


def open_output_writers(out_jsonl: str, out_csv: str, fieldnames: list[str], append: bool):
    jsonl_mode = "a" if append else "w"
    csv_mode = "a" if append else "w"
    jsonl_f = open(out_jsonl, jsonl_mode, encoding="utf-8")
    csv_f = open(out_csv, csv_mode, newline="", encoding="utf-8")
    writer = csv.DictWriter(csv_f, fieldnames=fieldnames)
    needs_header = True
    if append and os.path.exists(out_csv):
        try:
            needs_header = os.path.getsize(out_csv) == 0
        except OSError:
            needs_header = True
    if needs_header:
        writer.writeheader()
    return OutputWriters(jsonl_f, csv_f, writer)


def safe_filename(s: str, max_len: int = 160) -> str:
    keep = []
    for ch in s:
        if ch.isalnum() or ch in ("-", "_", ".", " "):
            keep.append(ch)
        else:
            keep.append("_")
    out = "".join(keep).strip().replace(" ", "_")
    return out[:max_len] if len(out) > max_len else out


def extract_text_from_html(html: str) -> tuple[str, str]:
    """
    Returns (title, text). Requires bs4 if used.
    """
    from bs4 import BeautifulSoup  # optional dependency

    soup = BeautifulSoup(html, "lxml")
    title = ""
    if soup.title and soup.title.string:
        title = soup.title.string.strip()

    # Remove script/style/noscript
    for tag in soup(["script", "style", "noscript", "header", "footer", "nav"]):
        tag.decompose()

    text = soup.get_text(separator="\n")
    # light cleanup
    lines = [ln.strip() for ln in text.splitlines()]
    lines = [ln for ln in lines if ln]
    return title, "\n".join(lines)


def fetch_warc_record_http(
    row: dict,
    filename: str,
    data_base: str,
    session: requests.Session,
    timeout: float,
    retries: int,
    backoff: float,
    retry_statuses: set[int] | None,
    requester_pays: bool,
):
    """
    Range-download a single WARC record (gzip member) from a WARC.gz file and return raw WARC bytes (decompressed).
    Requires row fields: offset, length
    """
    offset = row.get("offset")
    length = row.get("length")
    if not filename or offset is None or length is None:
        raise ValueError("Row missing filename/offset/length")

    try:
        offset_i = int(offset)
        length_i = int(length)
    except Exception as e:
        raise ValueError(f"Bad offset/length: {e}")

    url = f"{data_base.rstrip('/')}/{filename}"
    headers = {
        "Range": f"bytes={offset_i}-{offset_i + length_i - 1}",
    }
    if requester_pays:
        headers["x-amz-request-payer"] = "requester"

    r = request_with_retries(
        session,
        "GET",
        url,
        headers=headers,
        timeout=timeout,
        retries=retries,
        backoff=backoff,
        retry_statuses=retry_statuses,
    )

    # The returned bytes are a gzip member containing exactly one WARC record.
    decompressed = gzip.decompress(r.content)
    return decompressed


def fetch_warc_record(row: dict, user_agent: str = "cmn.py/1.0"):
    """
    Backward-compatible helper (HTTP, original filename).
    """
    session = make_session(user_agent)
    filename = row.get("filename") or ""
    return fetch_warc_record_http(
        row,
        filename=filename,
        data_base=DEFAULT_DATA_BASE,
        session=session,
        timeout=60.0,
        retries=2,
        backoff=1.0,
        retry_statuses=DEFAULT_RETRY_STATUSES,
        requester_pays=False,
    )


def get_s3_client(
    profile: str | None,
    region: str | None,
    endpoint: str | None,
    max_attempts: int,
):
    session = make_boto3_session(profile)
    cfg = BotoConfig(retries={"max_attempts": max_attempts, "mode": "standard"})
    return session.client("s3", region_name=region, endpoint_url=endpoint, config=cfg)


def fetch_warc_record_s3(
    row: dict,
    filename: str,
    s3_client,
    bucket: str,
    requester_pays: bool,
):
    offset = row.get("offset")
    length = row.get("length")
    if not filename or offset is None or length is None:
        raise ValueError("Row missing filename/offset/length")

    try:
        offset_i = int(offset)
        length_i = int(length)
    except Exception as e:
        raise ValueError(f"Bad offset/length: {e}")

    extra = {"RequestPayer": "requester"} if requester_pays else {}
    resp = s3_client.get_object(
        Bucket=bucket,
        Key=filename,
        Range=f"bytes={offset_i}-{offset_i + length_i - 1}",
        **extra,
    )
    data = resp["Body"].read()
    return gzip.decompress(data)


def warc_to_http_payload(warc_bytes: bytes, record_type: str) -> tuple[str, str, bytes]:
    """
    Parse WARC record to (warc_target_uri, http_headers_text, http_body_bytes).
    Requires warcio if used.
    """
    from warcio.archiveiterator import ArchiveIterator  # optional dependency

    desired = (record_type or "").strip().lower()
    if desired == "any":
        desired = ""

    bio = io.BytesIO(warc_bytes)
    for record in ArchiveIterator(bio):
        target_uri = record.rec_headers.get_header("WARC-Target-URI") or ""
        if desired and record.rec_type != desired:
            continue
        http_headers = record.http_headers
        headers_text = http_headers.to_str() if http_headers else ""
        body = record.content_stream().read()
        return target_uri, headers_text, body

    if desired:
        raise ValueError(f"No WARC record of type '{desired}' found")
    raise ValueError("No WARC record found")


def warn_if_suspicious_pattern(url_pattern: str, match_type: str):
    if match_type != "wildcard":
        return
    if "*" not in url_pattern:
        warn("matchType=wildcard but no '*' found in --url. Consider matchType=prefix/domain.")
    if "://" not in url_pattern and not url_pattern.startswith("*"):
        warn("Wildcard patterns often require a scheme (e.g. *://example.com/path*).")



def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--index-source", default="api", choices=["api", "athena"], help="Index backend: Common Crawl API or AWS Athena")
    ap.add_argument("--crawl", required=False, help="e.g., CC-MAIN-2026-04 (required in --index-source api)")
    ap.add_argument("--url", required=False, help='URL pattern, e.g. "*flood*" or "reliefweb.int/*flood*" (required in --index-source api)')
    ap.add_argument("--matchType", default="wildcard", choices=["exact", "prefix", "host", "domain", "wildcard"], help="CDX matchType")
    ap.add_argument("--filter", action="append", default=None, help='Repeatable. e.g. --filter "status:200" --filter "mime:text/html"')
    ap.add_argument("--no-default-status", action="store_true", help="Do not add default status:200 filter")
    ap.add_argument("--from", dest="from_yyyymmdd", default=None, help="YYYYMMDD lower bound (optional)")
    ap.add_argument("--to", dest="to_yyyymmdd", default=None, help="YYYYMMDD upper bound (optional)")
    ap.add_argument("--limit", type=int, default=200, help="Max index rows to collect (0 = no limit)")
    ap.add_argument("--server-limit", type=int, default=None, help="Limit applied at the index server (reduces transfer)")
    ap.add_argument("--page", type=int, default=None, help="Index API page number (optional)")
    ap.add_argument("--page-size", type=int, default=None, help="Index API page size (optional)")
    ap.add_argument("--auto-page", action="store_true", help="Iterate pages for large pulls (requires page-size)")
    ap.add_argument("--resume", action="store_true", help="Resume from checkpoint (use with --auto-page)")
    ap.add_argument("--checkpoint", default=None, help="Checkpoint JSON path for --auto-page/--resume")
    ap.add_argument("--sleep", type=float, default=0.0, help="Sleep seconds between index rows (optional)")
    ap.add_argument("--out-jsonl", default="cc_sample.jsonl", help="Output JSONL path")
    ap.add_argument("--out-csv", default="cc_sample.csv", help="Output CSV path")
    ap.add_argument("--fields", default=None, help='CSV fields list (comma-separated) or "all"')
    ap.add_argument("--dedupe-url", action="store_true", help="Deduplicate by canonicalized URL")
    ap.add_argument("--fetch-text", type=int, default=0, help="If >0: download this many WARC records and extract text")
    ap.add_argument("--text-dir", default="cc_texts", help="Directory for extracted text files")
    ap.add_argument("--record-type", default="response", help="WARC record type to extract (response, conversion, metadata, any)")
    ap.add_argument("--extract-mode", default="auto", choices=["auto", "html", "text"], help="auto=html for response, text otherwise")
    ap.add_argument("--include-headers", action="store_true", help="Include HTTP headers in extracted text files")
    ap.add_argument("--file-type", default="auto", choices=["auto", "warc", "wat", "wet"], help="Select filename type (warc/wat/wet) if offsets match")
    ap.add_argument("--filename-pattern", default=None, help="Override filename using format placeholders: {orig},{dir},{base},{stem},{ext},{file_type}")
    ap.add_argument("--allow-offset-mismatch", action="store_true", help="Suppress warning when overriding filename type/pattern")
    ap.add_argument("--index-base", default=DEFAULT_INDEX_BASE, help="Override Common Crawl index base URL")
    ap.add_argument("--data-base", default=DEFAULT_DATA_BASE, help="Override Common Crawl data base URL")
    ap.add_argument("--data-source", default="http", choices=["http", "s3"], help="Where to fetch WARC bytes from")
    ap.add_argument("--timeout", type=float, default=60.0, help="HTTP timeout in seconds")
    ap.add_argument("--retries", type=int, default=2, help="HTTP retry count for index/data requests")
    ap.add_argument("--retry-backoff", type=float, default=1.0, help="Retry backoff base in seconds")
    ap.add_argument("--user-agent", default="cmn.py/1.0", help="User-Agent header for HTTP requests")
    ap.add_argument("--requester-pays", action="store_true", help="Send requester-pays header for HTTP")
    ap.add_argument("--s3-bucket", default="commoncrawl", help="S3 bucket name (default: commoncrawl)")
    ap.add_argument("--s3-profile", default=None, help="AWS profile name for S3")
    ap.add_argument("--s3-region", default=None, help="AWS region for S3")
    ap.add_argument("--s3-endpoint", default=None, help="Custom S3 endpoint URL")
    ap.add_argument("--s3-requester-pays", action="store_true", help="Enable Requester Pays for S3")
    ap.add_argument("--auto-fallback", dest="auto_fallback", action="store_true", help="Auto-fallback from wildcard to prefix/domain on 400")
    ap.add_argument("--no-auto-fallback", dest="auto_fallback", action="store_false", help="Disable auto fallback")
    ap.add_argument("--athena-query", default=None, help="SQL query to run in Athena (required in --index-source athena unless --athena-query-file is set)")
    ap.add_argument("--athena-query-file", default=None, help="Path to SQL file for Athena query")
    ap.add_argument("--athena-database", default="ccindex", help="Athena database name")
    ap.add_argument("--athena-output", default=None, help="S3 output path for Athena query results, e.g. s3://my-bucket/athena-results/")
    ap.add_argument("--athena-workgroup", default=None, help="Athena workgroup name")
    ap.add_argument("--athena-profile", default=None, help="AWS profile name for Athena")
    ap.add_argument("--athena-region", default=None, help="AWS region for Athena")
    ap.add_argument("--athena-poll-seconds", type=float, default=2.0, help="Polling interval while waiting for Athena query completion")
    ap.add_argument("--athena-max-wait", type=float, default=1800.0, help="Max seconds to wait for Athena query completion")
    ap.set_defaults(auto_fallback=True)
    args = ap.parse_args()

    if args.index_source == "api":
        if not args.crawl:
            warn("--crawl is required when --index-source api")
            sys.exit(1)
        if not args.url:
            warn("--url is required when --index-source api")
            sys.exit(1)
        warn_if_suspicious_pattern(args.url, args.matchType)

    if (args.file_type in ("wat", "wet") or args.filename_pattern) and not args.allow_offset_mismatch:
        warn("Filename override in effect. Ensure offsets/lengths match the selected file type.")

    if args.index_source == "api":
        if args.resume and not args.auto_page:
            warn("--resume requires --auto-page")
            sys.exit(1)

        if args.resume and not args.checkpoint:
            warn("--resume requires --checkpoint")
            sys.exit(1)

        if args.checkpoint and not args.auto_page:
            warn("--checkpoint is only used with --auto-page; ignoring.")
    else:
        if args.auto_page:
            warn("--auto-page is only supported in --index-source api mode")
            sys.exit(1)
        if args.resume:
            warn("--resume is only supported in --index-source api mode")
            sys.exit(1)
        if args.checkpoint:
            warn("--checkpoint is only supported in --index-source api mode")
            sys.exit(1)
        if args.page is not None or args.page_size is not None or args.server_limit is not None:
            warn("--page/--page-size/--server-limit are only supported in --index-source api mode")
            sys.exit(1)
        if not args.athena_output:
            warn("--athena-output is required in --index-source athena mode")
            sys.exit(1)

    filters = []
    if not args.no_default_status:
        filters.append("status:200")
    if args.filter:
        filters.extend(args.filter)

    # Deduplicate filters while preserving order
    seen_filters = set()
    deduped_filters = []
    for f in filters:
        if f not in seen_filters:
            deduped_filters.append(f)
            seen_filters.add(f)

    limit = args.limit if args.limit and args.limit > 0 else None

    effective_match_type = args.matchType
    effective_url_pattern = args.url

    rows_for_text: list[dict] = []

    if args.index_source == "api" and args.auto_page:
        if args.fields and args.fields.strip().lower() == "all":
            warn("--fields all is not supported with --auto-page; provide explicit fields instead.")
            sys.exit(1)

        if args.server_limit is not None:
            warn("--server-limit is ignored with --auto-page")
            server_limit = None
        else:
            server_limit = args.server_limit

        page_size = args.page_size
        if page_size is None:
            page_size = 1000
            warn("--auto-page set without --page-size; defaulting to 1000")

        start_page = 0 if args.page is None else args.page
        rows_written = 0
        append = False

        if args.resume:
            if not os.path.exists(args.checkpoint):
                warn(f"Checkpoint not found: {args.checkpoint}")
                sys.exit(1)
            state = load_checkpoint(args.checkpoint)
            if state.get("crawl") and state.get("crawl") != args.crawl:
                warn("Checkpoint crawl does not match current --crawl")
                sys.exit(1)
            if state.get("url") and state.get("url") != args.url:
                warn("Checkpoint url does not match current --url")
                sys.exit(1)
            if state.get("match_type") and state.get("match_type") != args.matchType:
                warn("Checkpoint matchType does not match current --matchType")
                sys.exit(1)

            start_page = state.get("next_page", start_page)
            rows_written = state.get("rows_written", 0)
            effective_match_type = state.get("match_type", effective_match_type)
            effective_url_pattern = state.get("url_pattern", effective_url_pattern)
            append = True

        if args.fields:
            fieldnames = [f.strip() for f in args.fields.split(",") if f.strip()]
        else:
            fieldnames = DEFAULT_FIELDS

        session = make_session(args.user_agent)
        seen = set()

        with open_output_writers(args.out_jsonl, args.out_csv, fieldnames, append) as (jsonl_f, csv_f, writer):
            page = start_page
            while True:
                if limit is not None and rows_written >= limit:
                    break

                remaining = None if limit is None else (limit - rows_written)
                meta = {}
                log_prefix = f"[+] Index page {page} query:\n"

                try:
                    count_page = 0
                    for row in iter_cdx_with_fallback(
                        crawl=args.crawl,
                        url_pattern=effective_url_pattern,
                        match_type=effective_match_type,
                        filters=deduped_filters,
                        from_yyyymmdd=args.from_yyyymmdd,
                        to_yyyymmdd=args.to_yyyymmdd,
                        index_base=args.index_base,
                        server_limit=server_limit,
                        page=page,
                        page_size=page_size,
                        session=session,
                        timeout=args.timeout,
                        retries=args.retries,
                        backoff=args.retry_backoff,
                        retry_statuses=DEFAULT_RETRY_STATUSES,
                        sleep_s=args.sleep,
                        limit=remaining,
                        allow_fallback=args.auto_fallback and rows_written == 0,
                        log_prefix=log_prefix,
                        meta=meta,
                    ):
                        u = row.get("url", "")
                        if args.dedupe_url and u:
                            key = u.strip().lower()
                            if key in seen:
                                continue
                            seen.add(key)

                        jsonl_f.write(json.dumps(row, ensure_ascii=False) + "\n")
                        writer.writerow({k: row.get(k, "") for k in fieldnames})

                        if args.fetch_text > 0 and len(rows_for_text) < args.fetch_text:
                            rows_for_text.append(row)

                        rows_written += 1
                        count_page += 1
                        if limit is not None and rows_written >= limit:
                            break

                    if meta.get("fallback_used"):
                        effective_match_type = meta.get("match_type", effective_match_type)
                        effective_url_pattern = meta.get("url_pattern", effective_url_pattern)
                        if rows_written > 0:
                            warn("Fallback occurred after writing rows; aborting to avoid mixed queries.")
                            sys.exit(1)

                except requests.HTTPError as e:
                    warn(f"HTTP error from index: {e}")
                    warn("Tip: try a different crawl id or loosen your query.")
                    sys.exit(1)
                except requests.exceptions.ChunkedEncodingError as e:
                    warn(f"Index stream error: {e}")
                    warn("Tip: try --server-limit 1000 or reduce --limit to avoid large streams.")
                    sys.exit(1)

                if count_page == 0:
                    break

                page += 1
                if args.checkpoint:
                    save_checkpoint(
                        args.checkpoint,
                        {
                            "crawl": args.crawl,
                            "url": args.url,
                            "match_type": args.matchType,
                            "url_pattern": effective_url_pattern,
                            "next_page": page,
                            "rows_written": rows_written,
                            "page_size": page_size,
                            "ts": time.time(),
                        },
                    )

        if rows_written == 0:
            warn("No results. Try a broader --url pattern or remove some --filter.")
            sys.exit(2)

        info(f"[+] Wrote JSONL: {args.out_jsonl} ({rows_written} rows)")
        info(f"[+] Wrote CSV:  {args.out_csv}")

    elif args.index_source == "api":
        index_url = build_index_url(
            crawl=args.crawl,
            url_pattern=effective_url_pattern,
            match_type=effective_match_type,
            filters=deduped_filters,
            from_yyyymmdd=args.from_yyyymmdd,
            to_yyyymmdd=args.to_yyyymmdd,
            index_base=args.index_base,
            server_limit=args.server_limit,
            page=args.page,
            page_size=args.page_size,
        )
        info(f"[+] Index query:\n{index_url}\n")

        rows: list[dict] = []
        seen = set()

        try:
            session = make_session(args.user_agent)
            meta = {}
            for row in iter_cdx_with_fallback(
                crawl=args.crawl,
                url_pattern=effective_url_pattern,
                match_type=effective_match_type,
                filters=deduped_filters,
                from_yyyymmdd=args.from_yyyymmdd,
                to_yyyymmdd=args.to_yyyymmdd,
                index_base=args.index_base,
                server_limit=args.server_limit,
                page=args.page,
                page_size=args.page_size,
                session=session,
                timeout=args.timeout,
                retries=args.retries,
                backoff=args.retry_backoff,
                retry_statuses=DEFAULT_RETRY_STATUSES,
                sleep_s=args.sleep,
                limit=limit,
                allow_fallback=args.auto_fallback,
                log_prefix=None,
                meta=meta,
            ):
                u = row.get("url", "")
                if args.dedupe_url and u:
                    key = u.strip().lower()
                    if key in seen:
                        continue
                    seen.add(key)
                rows.append(row)
                if args.fetch_text > 0 and len(rows_for_text) < args.fetch_text:
                    rows_for_text.append(row)
        except requests.HTTPError as e:
            warn(f"HTTP error from index: {e}")
            warn("Tip: try a different crawl id or loosen your query.")
            sys.exit(1)
        except requests.exceptions.ChunkedEncodingError as e:
            warn(f"Index stream error: {e}")
            warn("Tip: try --server-limit 1000 or reduce --limit to avoid large streams.")
            sys.exit(1)

        if not rows:
            warn("No results. Try a broader --url pattern or remove some --filter.")
            sys.exit(2)

        # Save JSONL
        write_jsonl(args.out_jsonl, rows)
        info(f"[+] Wrote JSONL: {args.out_jsonl} ({len(rows)} rows)")

        # Save CSV
        if args.fields:
            if args.fields.strip().lower() == "all":
                all_fields = set()
                for r in rows:
                    all_fields.update(r.keys())
                fieldnames = sorted(all_fields)
            else:
                fieldnames = [f.strip() for f in args.fields.split(",") if f.strip()]
        else:
            fieldnames = DEFAULT_FIELDS
        write_csv(args.out_csv, rows, fieldnames)
        info(f"[+] Wrote CSV:  {args.out_csv}")

    else:
        try:
            athena_query = read_athena_query(args).strip()
        except Exception as e:
            warn(str(e))
            sys.exit(1)
        if not athena_query:
            warn("Athena query is empty.")
            sys.exit(1)

        info("[+] Athena query submission...")
        rows: list[dict] = []
        seen = set()
        try:
            athena_session = make_boto3_session(args.athena_profile)
            athena_client = athena_session.client("athena", region_name=args.athena_region)
            query_execution_id = start_athena_query(
                athena_client,
                query=athena_query,
                database=args.athena_database,
                output_location=args.athena_output,
                workgroup=args.athena_workgroup,
            )
            info(f"[+] Athena query id: {query_execution_id}")
            wait_for_athena_query(
                athena_client,
                query_execution_id=query_execution_id,
                poll_seconds=args.athena_poll_seconds,
                max_wait_seconds=args.athena_max_wait,
            )
            info("[+] Athena query succeeded. Downloading rows...")
            for raw_row in iter_athena_results(athena_client, query_execution_id, limit=limit):
                row = normalize_index_row(raw_row)
                u = row.get("url", "")
                if args.dedupe_url and u:
                    key = u.strip().lower()
                    if key in seen:
                        continue
                    seen.add(key)
                rows.append(row)
                if args.fetch_text > 0 and len(rows_for_text) < args.fetch_text:
                    rows_for_text.append(row)
        except (BotoCoreError, ClientError, NoCredentialsError, RuntimeError, TimeoutError) as e:
            warn(f"Athena error: {e}")
            sys.exit(1)

        if not rows:
            warn("No Athena results.")
            sys.exit(2)

        write_jsonl(args.out_jsonl, rows)
        info(f"[+] Wrote JSONL: {args.out_jsonl} ({len(rows)} rows)")

        if args.fields:
            if args.fields.strip().lower() == "all":
                all_fields = set()
                for r in rows:
                    all_fields.update(r.keys())
                fieldnames = sorted(all_fields)
            else:
                fieldnames = [f.strip() for f in args.fields.split(",") if f.strip()]
        else:
            fieldnames = DEFAULT_FIELDS
        write_csv(args.out_csv, rows, fieldnames)
        info(f"[+] Wrote CSV:  {args.out_csv}")

    # Optional: fetch text from first N rows
    if args.fetch_text > 0:
        if not rows_for_text:
            warn("No rows available for text extraction.")
            sys.exit(2)
        os.makedirs(args.text_dir, exist_ok=True)
        n = min(args.fetch_text, len(rows_for_text))
        info(f"[+] Fetching & extracting text for {n} records...")

        ok = 0
        session = make_session(args.user_agent)
        s3_client = None
        if args.data_source == "s3":
            try:
                s3_client = get_s3_client(
                    profile=args.s3_profile,
                    region=args.s3_region,
                    endpoint=args.s3_endpoint,
                    max_attempts=max(1, args.retries + 1),
                )
            except Exception as e:
                warn(f"S3 client error: {e}")
                sys.exit(3)

        warned_offset = False
        for i in range(n):
            row = rows_for_text[i]
            try:
                filename = resolve_filename(row, args.file_type, args.filename_pattern)
                if not warned_offset and filename != row.get("filename") and not args.allow_offset_mismatch:
                    warn("Using overridden filename. Ensure offsets/lengths match this file type.")
                    warned_offset = True

                if args.data_source == "s3":
                    warc_bytes = fetch_warc_record_s3(
                        row, filename, s3_client, args.s3_bucket, args.s3_requester_pays
                    )
                else:
                    warc_bytes = fetch_warc_record_http(
                        row,
                        filename=filename,
                        data_base=args.data_base,
                        session=session,
                        timeout=args.timeout,
                        retries=args.retries,
                        backoff=args.retry_backoff,
                        retry_statuses=DEFAULT_RETRY_STATUSES,
                        requester_pays=args.requester_pays,
                    )
                target_uri, headers_text, body = warc_to_http_payload(
                    warc_bytes, record_type=args.record_type
                )

                # decode body
                try:
                    payload = body.decode("utf-8", errors="replace")
                except Exception:
                    payload = body.decode(errors="replace")

                extract_mode = args.extract_mode
                if extract_mode == "auto":
                    extract_mode = "html" if args.record_type == "response" else "text"
                if extract_mode == "html":
                    title, text = extract_text_from_html(payload)
                else:
                    title, text = "", payload

                ts = row.get("timestamp", "")
                out_base = safe_filename(f"{i:03d}_{ts}_{title[:60] if title else 'page'}")
                out_path = os.path.join(args.text_dir, out_base + ".txt")

                with open(out_path, "w", encoding="utf-8") as f:
                    f.write(f"URL: {row.get('url','')}\n")
                    f.write(f"CAPTURE_TIMESTAMP: {ts}\n")
                    f.write(f"WARC_TARGET_URI: {target_uri}\n\n")
                    if args.include_headers and headers_text:
                        f.write("HTTP_HEADERS:\n")
                        f.write(headers_text)
                        f.write("\n\n")
                    if title:
                        f.write(f"TITLE: {title}\n\n")
                    f.write(text)

                ok += 1
            except (BotoCoreError, ClientError, NoCredentialsError) as e:
                warn(f"S3 error at {i} ({row.get('url','')}): {e}")
                continue
            except Exception as e:
                warn(f"Skip {i} ({row.get('url','')}): {e}")
                continue

        info(f"[+] Extracted {ok}/{n} text files into: {args.text_dir}")


if __name__ == "__main__":
    main()
