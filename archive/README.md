# Archive

Code kept for provenance only. Nothing here is part of the `desi-ipod-builder`
workflow, nothing here is imported by `src/ipod/`, and nothing here is covered
by the test suite.

## `chat_csv_cleanup.py`

A standalone PySpark script that reads a CSV with a temporary `###` delimiter,
strips backslashes and commas from every field, restores commas, and writes the
result back out.

This was the only file on `main` before the workflow was merged in (PR #1), and
it has no relationship to that workflow: no shared imports, no shared data
format, no shared purpose. It is retained rather than deleted so the early
history stays readable, and it is kept out of the repo root so the project
structure is unambiguous to a first-time reader.

It is not maintained.
