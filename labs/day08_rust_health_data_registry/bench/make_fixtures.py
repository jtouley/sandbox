"""Write the smoke journey's synthetic rows (tests/smoke/fixtures.py in the original) as
newline-delimited JSON.

Run from a checkout of the original, which this script imports:
    uv run --frozen python <this file> <out dir>
The rows are hand-written and made up (no real data); write_ndjson is the original's own writer.
"""

import sys
from pathlib import Path

sys.path.insert(0, ".")

from health_data_registry.store import write_ndjson  # noqa: E402
from tests.smoke.fixtures import CENSUS, CENSUS_ROWS, NNDSS, NNDSS_ROWS  # noqa: E402

out = Path(sys.argv[1])
out.mkdir(parents=True, exist_ok=True)
for ds_id, rows in ((NNDSS, NNDSS_ROWS), (CENSUS, CENSUS_ROWS)):
    write_ndjson(out / f"{ds_id}.ndjson", rows)
    print(ds_id, len(rows))
