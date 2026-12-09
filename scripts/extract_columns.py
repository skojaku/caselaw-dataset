"""Keep selected columns of a CourtListener bulk CSV.

Reads the CSV on stdin and writes a standard (RFC 4180) CSV with only the
named columns to stdout, so multi-hundred-GB tables such as opinions.csv
(which carries full opinion text) never touch the disk:

    curl -sf URL | bzcat | python extract_columns.py id cluster_id > out.csv

CourtListener bulk CSVs are written by PostgreSQL COPY with ESCAPE '\\':
quotes inside a field appear as \\" rather than "". The default csv dialect
misreads these, so input is parsed with escapechar="\\".
"""

import csv
import sys

csv.field_size_limit(sys.maxsize)


MAX_BAD_FRACTION = 1e-4


def extract_columns(src, dst, columns: list[str], log=sys.stderr) -> tuple[int, int]:
    """Copy `columns` from CourtListener CSV `src` to standard CSV `dst`.

    Rows whose field count differs from the header (a sign of misparsing)
    are skipped. Returns (rows written, rows skipped). Raises ValueError if
    a column is missing from the header.
    """
    reader = csv.reader(src, escapechar="\\")
    header = next(reader)
    missing = [c for c in columns if c not in header]
    if missing:
        raise ValueError(f"columns not in header: {missing}; header: {header}")
    idx = [header.index(c) for c in columns]
    writer = csv.writer(dst, lineterminator="\n")
    writer.writerow(columns)
    n = bad = 0
    for row in reader:
        if len(row) != len(header):
            bad += 1
            if bad <= 5:
                print(f"skipping row with {len(row)} fields: {row[:3]}", file=log)
            continue
        writer.writerow([row[i] for i in idx])
        n += 1
    return n, bad


if __name__ == "__main__":
    src = open(sys.stdin.fileno(), newline="", encoding="utf-8", errors="replace")
    dst = open(sys.stdout.fileno(), "w", newline="", encoding="utf-8")
    n, bad = extract_columns(src, dst, sys.argv[1:])
    dst.flush()
    print(f"extract_columns: {n:,} rows kept, {bad:,} skipped", file=sys.stderr)
    if bad > MAX_BAD_FRACTION * max(n, 1):
        sys.exit(f"extract_columns: too many malformed rows ({bad:,} of {n + bad:,})")
