# cmncrwl - requirements and install

Common Crawl cmn.py Guide for all commoncrawl lovers ((and Those Who Were Forced to Struggle ^^)


Overview

cmn.py queries the Common Crawl CDXJ index and writes index rows to JSONL/CSV. It can
optionally fetch the archived content using WARC pointers (filename/offset/length) and
extract text. It supports HTTP or S3 fetching, retries, paging/resume, wildcard fallback,
and filename overrides for WARC/WAT/WET.

Setup


1.dependencies(requirements.txt)


Quick Start
-----------
Small sample from a domain:
  python cmn.py --crawl CC-MAIN-2026-04 --url "reliefweb.int" --matchType domain --limit 200 --out-jsonl sample.jsonl --out-csv sample.csv

Core Options
------------
--crawl            Crawl ID (e.g., CC-MAIN-2026-04)
--url              URL pattern (exact/prefix/host/domain/wildcard)
--matchType        exact | prefix | host | domain | wildcard
--filter           Repeatable filters, e.g. "status:200" or "mime:text/html"
--no-default-status  Disable default status:200 filter
--from/--to         Date bounds in YYYYMMDD
--limit             Max rows to collect (0 = no limit)

MatchType Tips
--------------
Use the most stable matchType you can:
- prefix: all pages under a URL prefix
- domain: all subdomains of a domain
- wildcard: flexible but can 400 if malformed

Examples:
  --url "https://reliefweb.int/report/" --matchType prefix
  --url "reliefweb.int" --matchType domain
  --url "*://reliefweb.int/*flood*" --matchType wildcard

Wildcard Auto-Fallback (default on)
-----------------------------------
If a wildcard query returns 400, cmn.py will auto-fallback to prefix then domain.
Disable it with:
  --no-auto-fallback

Filters
-------
Add filters as needed (repeatable):
  --filter "mime:text/html"
Disable default status filter:
  --no-default-status

Time Windows
------------
  --from 20260101 --to 20260301

Paging and Resume (large pulls)
-------------------------------
Use auto-page for large pulls:
  python cmn.py --crawl CC-MAIN-2026-04 --url "reliefweb.int" --matchType domain \
    --auto-page --page-size 1000 --checkpoint cc.ckpt.json --limit 5000

Resume later:
  python cmn.py --crawl CC-MAIN-2026-04 --url "reliefweb.int" --matchType domain \
    --auto-page --page-size 1000 --checkpoint cc.ckpt.json --resume --limit 5000

Notes:
- --fields all is not allowed with --auto-page (use explicit fields).
- --server-limit is ignored when --auto-page is set.

Output Fields
-------------
Default CSV fields:
  url,urlkey,timestamp,status,mime,languages,filename,offset,length,digest

Custom fields:
  --fields "url,timestamp,status,mime,filename,offset,length"

All fields (non-paged only):
  --fields all

Text Extraction (WARC)
----------------------
Fetch and extract text from first N rows:
  python cmn.py --crawl CC-MAIN-2026-04 --url "reliefweb.int" --matchType domain --fetch-text 10 --text-dir texts

Record type and extraction mode:
  --record-type response
  --extract-mode auto   (html for response, text otherwise)

Include HTTP headers in extracted files:
  --include-headers

HTTP vs S3 Data Fetch
---------------------
HTTP is simplest (no creds). S3 is better for large-scale AWS processing.

S3 example (Requester Pays):
  python cmn.py --crawl CC-MAIN-2026-04 --url "reliefweb.int" --matchType domain \
    --fetch-text 5 --data-source s3 --s3-requester-pays

Optional:
  --s3-profile myprofile --s3-region us-east-1

WARC/WAT/WET Filename Overrides
-------------------------------
By default, offsets refer to WARC. You can override filename selection, but only if
offsets are known to match that file type.

Force WET filename (use with caution):
  --file-type wet --allow-offset-mismatch

Custom filename transform:
  --filename-pattern "{dir}/{stem}.{file_type}.gz" --allow-offset-mismatch

Placeholders:
  {orig} {dir} {base} {stem} {ext} {file_type}

-Errors that you might face-

HTTP 400: invalid wildcard pattern (auto-fallback should help)
ChunkedEncodingError: reduce --limit or use --server-limit
S3 AccessDenied: need credentials and --s3-requester-pays
No results: loosen filters or use matchType=domain

usage patt4rns ( recommeneded )
--------------------
Small proof sample:
  python cmn.py --crawl CC-MAIN-2026-04 --url "whateverurl" --matchType domain --limit 200

Report pages only  USE THIS
  python cmn.py --crawl CC-MAIN-2026-04 --url "https://belastingiest/[[***PAGESSS**]]]/" --matchType prefix --filter "mime:text/html" --limit 200

Wildcard with fallback:
  python cmn.py --crawl CC-MAIN-2026-04 --url "*://reliefw/*flood*" --matchType wildcard --limit 200


```powershell
python -m venv venv
venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Notes:
This project expects Python 3.10+ (uses modern typing syntax).
`bs4` uses `lxml` as the parser; both are included.
`warcio` is required for WARC parsing when using the `--fetch-text` option.
