"""Shared test data for the bytes-field rule (project statement: "If the bytes field is missing
or represented by -, it must be treated as 0").

Every expected value below is written out by hand. None of it is computed with the contract
regex or the Python reference engine, so a bug shared by the regex and every engine cannot make
these tests pass.

Used by tests/test_bytes_field.py (no services needed) and tests/integration/bytes_backends.py
(the four real engines).
"""

# Valid lines: (case, raw line, expected bytes_transferred). Each case has its own day and path,
# so the expected Q1 and Q2 rows identify the case.
VALID = [
    ("numeric",           'h1 - - [01/Jul/1995:00:00:01 -0400] "GET /numeric.html HTTP/1.0" 200 1234', 1234),
    ("dash",              'h2 - - [02/Jul/1995:00:00:01 -0400] "GET /dash.html HTTP/1.0" 200 -', 0),
    ("omitted",           'h3 - - [03/Jul/1995:00:00:01 -0400] "GET /omitted.html HTTP/1.0" 200', 0),
    ("empty",             'h4 - - [04/Jul/1995:00:00:01 -0400] "GET /empty.html HTTP/1.0" 304 ', 0),
    ("empty_two_spaces",  'h5 - - [05/Jul/1995:00:00:01 -0400] "GET /empty2.html HTTP/1.0" 404  ', 0),
    ("numeric_over_2^31", 'h6 - - [06/Jul/1995:00:00:01 -0400] "GET /big.bin HTTP/1.0" 200 5000000000', 5000000000),
    ("zero",              'h7 - - [07/Jul/1995:00:00:01 -0400] "GET /zero.html HTTP/1.0" 200 0', 0),
]

# Lines that must stay malformed.
MALFORMED = [
    ("truncated_alyssa",     "alyssa.p"),        # the real last line of NASA_access_log_Jul95
    ("truncated_request",    'h8 - - [08/Jul/1995:00:00:01 -0400] "GET /cut'),
    ("no_status_or_bytes",   'h8 - - [08/Jul/1995:00:00:01 -0400] "GET /x HTTP/1.0"'),
    ("nonnumeric_bytes",     'h8 - - [08/Jul/1995:00:00:01 -0400] "GET /x HTTP/1.0" 200 abc'),
    ("digits_then_letter",   'h8 - - [08/Jul/1995:00:00:01 -0400] "GET /x HTTP/1.0" 200 12x'),
    ("negative_bytes",       'h8 - - [08/Jul/1995:00:00:01 -0400] "GET /x HTTP/1.0" 200 -5'),
    ("two_spaces_before",    'h8 - - [08/Jul/1995:00:00:01 -0400] "GET /x HTTP/1.0" 200  1234'),
    ("extra_field_after",    'h8 - - [08/Jul/1995:00:00:01 -0400] "GET /x HTTP/1.0" 200 1234 extra'),
    ("bytes_but_no_status",  'h8 - - [08/Jul/1995:00:00:01 -0400] "GET /x HTTP/1.0" 1234'),
]

LINES = [line for _, line, _ in VALID] + [line for _, line in MALFORMED]

# Expected query results, written by hand (dates and paths as above).
EXPECTED_Q1 = sorted([                 # log_date, status_code, request_count, total_bytes
    ["1995-07-01", "200", "1", "1234"],
    ["1995-07-02", "200", "1", "0"],
    ["1995-07-03", "200", "1", "0"],
    ["1995-07-04", "304", "1", "0"],
    ["1995-07-05", "404", "1", "0"],
    ["1995-07-06", "200", "1", "5000000000"],
    ["1995-07-07", "200", "1", "0"],
])
EXPECTED_Q2 = sorted([                 # resource_path, request_count, total_bytes, distinct_host_count
    ["/numeric.html", "1", "1234", "1"],
    ["/dash.html", "1", "0", "1"],
    ["/omitted.html", "1", "0", "1"],
    ["/empty.html", "1", "0", "1"],
    ["/empty2.html", "1", "0", "1"],
    ["/big.bin", "1", "5000000000", "1"],
    ["/zero.html", "1", "0", "1"],
])
# Q3 per (date, hour): only the 404 line on 5 July is an error.
EXPECTED_Q3 = sorted([                 # log_date, log_hour, errors, total, distinct_error_hosts
    ["1995-07-01", "0", "0", "1", "0"],
    ["1995-07-02", "0", "0", "1", "0"],
    ["1995-07-03", "0", "0", "1", "0"],
    ["1995-07-04", "0", "0", "1", "0"],
    ["1995-07-05", "0", "1", "1", "1"],
    ["1995-07-06", "0", "0", "1", "0"],
    ["1995-07-07", "0", "0", "1", "0"],
])
EXPECTED_MALFORMED = sorted([line] for _, line in MALFORMED)
EXPECTED_COUNTS = (16, 7, 9)           # records read, valid, malformed
