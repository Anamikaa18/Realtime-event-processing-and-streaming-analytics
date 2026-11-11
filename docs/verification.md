# Verification record

Execution environment: Python 3.13.5, pytest 9.0.2. Package installation was attempted using `pip install -r requirements.txt`, but this environment could not resolve the configured package index (DNS/network unavailable). Apache Beam was therefore not installed.

## Results actually observed

| Check | Result | Evidence |
|---|---|---|
| `python -m pytest -q tests/test_validation.py` | PASS — 5 passed | Executed locally |
| `python -m compileall -q src tests` | PASS | Executed locally |
| `python -m pytest -q` | BLOCKED — collection error | `ModuleNotFoundError: No module named 'apache_beam'` while importing the Beam integration test |
| `python -m streaming_analytics.pipeline ...` | NOT RUN | Beam unavailable |
| Output file inspection | NOT RUN | Local pipeline did not execute; no pipeline output files are claimed |
| Pub/Sub / Dataflow / BigQuery | NOT DEPLOYED | No GCP project or credentials were used |

## Commands used

```powershell
pip install -r requirements.txt
$env:PYTHONPATH = "src"
python -m pytest -q tests/test_validation.py
python -m compileall -q src tests
python -m pytest -q
python -m streaming_analytics.pipeline --input data/events.jsonl --output-dir outputs
```

The sample generator was executed successfully and wrote 16 input records. The sample's expected content is 12 distinct valid event IDs (plus one duplicate record) and 3 deliberately invalid records. This expectation is defined by the generator and asserted by the integration test, but output routing and aggregation remain unverified until the Beam integration test passes in an environment where the pinned dependency can be installed.
