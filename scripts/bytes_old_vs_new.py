"""Old vs new envelope regex on every line of both raw NASA files: the valid/malformed decision
and all 13 captures must be identical (the optional bytes token must change nothing on real data).

    .venv/bin/python scripts/bytes_old_vs_new.py
"""
import re, sys, collections
from pathlib import Path
P = Path(__file__).resolve().parent.parent
OLD = r'''^([^ ]+) ([^ ]+) ([^ ]+) \[([0-9]{2})/([A-Za-z]{3})/([0-9]{4}):([0-9]{2}):([0-9]{2}):([0-9]{2}) ([+-][0-9]{4})\] "(.*)" ([0-9]{3}) ([0-9]+|-) *$'''   # envelope.regex before 29 Nov 2026
old = re.compile(OLD, re.S | re.A)
new = re.compile((P / "contracts/envelope.regex").read_text().strip(), re.S | re.A)
sys.argv[1:] = [str(P / "data/NASA_access_log_Jul95"), str(P / "data/NASA_access_log_Aug95")]
MON = set("Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split())
st = collections.Counter(); diffs = []
for path in sys.argv[1:]:
    lines = open(path, "rb").read().split(b"\n")
    if lines and lines[-1] == b"": lines.pop()
    for raw in lines:
        s = (raw[:-1] if raw.endswith(b"\r") else raw).decode("utf-8", "replace")
        mo, mn = old.match(s), new.match(s)
        ok_o = bool(mo) and mo.group(5) in MON
        ok_n = bool(mn) and mn.group(5) in MON
        st["lines"] += 1; st["valid_old"] += ok_o; st["valid_new"] += ok_n
        if ok_o != ok_n or (ok_o and mo.groups() != mn.groups()):
            diffs.append(s)
print(dict(st)); print("lines with any difference:", len(diffs)); print(diffs[:10])
