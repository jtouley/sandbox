"""Write a URL and address list, and the original fetch guard's verdicts on it, for the fetch-guard
parity check.

    # standard library only: writes the inputs
    python3 py_fetchguard.py cases <out.jsonl>
    # in the original's checkout: prints verdicts
    uv run --frozen python py_fetchguard.py verdicts <in.jsonl>

The inputs are hand-picked edge cases (schemes, ports, userinfo, IDNA, percent-encoding, IPv4 and
IPv6 special ranges) and seeded random addresses. Nothing here opens a connection: validate_url and
is_public_address are pure."""

import ipaddress
import json
import random
import sys

HOSTS = ["data.cdc.gov"]
URLS = [
    "https://data.cdc.gov/resource/x8jf-txib.json",
    "http://data.cdc.gov/resource/x.json",
    "https://data.cdc.gov:443/a",
    "https://data.cdc.gov:8443/a",
    "https://DATA.CDC.GOV/a",
    "https://data.cdc.gov./a",
    "https://user@data.cdc.gov/a",
    "https://user:pw@data.cdc.gov/a",
    "https://evil.com/data.cdc.gov",
    "https://data.cdc.gov.evil.com/a",
    "https://evil.com#@data.cdc.gov/",
    "https://data.cdc.gov\\@evil.com/",
    "ftp://data.cdc.gov/a",
    "file:///etc/passwd",
    "https:///a",
    "https://",
    "",
    "https://data.cdc.gov/a?x=1#frag",
    "https://data.cdc.gov/%2e%2e/a",
    "HTTPS://data.cdc.gov/a",
    "https://data.cdc.gov:/a",
    "https://data.cdc.gov:0/a",
    "https://data.cdc.gov:abc/a",
    "https://[::1]/a",
    "https://127.0.0.1/a",
    "https://data.cdc.gov/a b",
    "https://data.cdc.gov/\x00",
    "https://data.cdc.gov/\n",
    "https://data.cdc.gov" + "/a" * 2000,
    " https://data.cdc.gov/a",
    "https://data.cdc.gov/a ",
    "https://xn--dta-cdc-gov/a",
    "https://data.cdc.gov:65536/a",
    "https://data.cdc.gov:443:443/a",
    "//data.cdc.gov/a",
    "https:data.cdc.gov/a",
    "https://data.cdc.gov/resource/x.json?$limit=5&$offset=0",
    "https://data.cdc.gov\t/a",
    "https://da\tta.cdc.gov/a",
    "https://data.cdc.gov/é",
    "https://dàta.cdc.gov/a",
    "https://data.cdc.gov?x",
    "https://data.cdc.gov#x",
]
IPS = [
    "8.8.8.8",
    "1.1.1.1",
    "127.0.0.1",
    "10.0.0.1",
    "172.16.0.1",
    "172.31.255.255",
    "172.32.0.1",
    "192.168.1.1",
    "169.254.169.254",
    "100.64.0.1",
    "100.127.255.255",
    "0.0.0.0",
    "255.255.255.255",
    "224.0.0.1",
    "240.0.0.1",
    "192.0.0.1",
    "192.0.0.9",
    "192.0.0.10",
    "192.0.2.1",
    "198.18.0.1",
    "198.51.100.1",
    "203.0.113.1",
    "192.88.99.1",
    "::1",
    "::",
    "fe80::1",
    "fc00::1",
    "fd00::1",
    "ff02::1",
    "2001:db8::1",
    "2001::1",
    "2001:4860:4860::8888",
    "::ffff:127.0.0.1",
    "::ffff:8.8.8.8",
    "64:ff9b::808:808",
    "64:ff9b:1::808:808",
    "2002::1",
    "100::1",
    "2001:10::1",
    "2001:20::1",
    "3fff::1",
    "5f00::1",
    "2620:4f:8000::1",
]


def cases(out):
    rng = random.Random(20261220)
    rows = [{"url": u} for u in URLS] + [{"ip": i} for i in IPS]
    for _ in range(3000):
        rows.append({"ip": str(ipaddress.IPv4Address(rng.getrandbits(32)))})
    for _ in range(2000):
        rows.append({"ip": str(ipaddress.IPv6Address(rng.getrandbits(128)))})
    for prefix in [
        "2001:0::",
        "fc00::",
        "fe80::",
        "64:ff9b::",
        "::ffff:0:0",
        "2002::",
        "100::",
        "ff00::",
    ]:
        base = int(ipaddress.IPv6Address(prefix))
        for _ in range(100):
            rows.append({"ip": str(ipaddress.IPv6Address(base | rng.getrandbits(80)))})
    with open(out, "w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r) + "\n")
    print(len(rows))


def verdicts(path):
    from health_data_registry.fetch import FetchRefused, is_public_address, validate_url

    for line in open(path, encoding="utf-8"):
        r = json.loads(line)
        if "url" in r:
            try:
                validate_url(r["url"], frozenset(HOSTS))
                print(json.dumps({"url": r["url"], "ok": True, "code": None}))
            except FetchRefused as e:
                print(json.dumps({"url": r["url"], "ok": False, "code": e.code}))
        else:
            print(
                json.dumps(
                    {"ip": r["ip"], "public": is_public_address(ipaddress.ip_address(r["ip"]))}
                )
            )


if __name__ == "__main__":
    {"cases": cases, "verdicts": verdicts}[sys.argv[1]](sys.argv[2])
