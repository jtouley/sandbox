"""Load the lab's synthetic fixtures into a local lake with the hdr CLI (run from the lab folder).

    python3 dev_lake.py <hdr binary> <lake folder>

Each run adds a new snapshot and moves LATEST to it; nothing is deleted. Standard library only."""

import subprocess
import sys

DATASETS = ["cdc_nndss_weekly", "census_county_pop"]


def main():
    hdr, lake = sys.argv[1], sys.argv[2]
    for ds in DATASETS:
        subprocess.run(
            [
                hdr,
                "refresh-from-fixture",
                "--root",
                "crates/hdr-registry/tests/fixtures",
                "--lake",
                lake,
                "--dataset",
                ds,
                "--file",
                f"fixtures/lake_input/{ds}.ndjson",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )
    print(f"{lake}: {', '.join(DATASETS)}")


if __name__ == "__main__":
    main()
