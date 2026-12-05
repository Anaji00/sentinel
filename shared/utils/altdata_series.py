"""
shared/utils/altdata_series.py

Four more free series, each as (series, day, value). Pure parsing and the fixed company lists of their registered tests
(reports/Alternative data pre-registration - 2 Dec.md, Amendment 3).

  npm       daily downloads of one package each company publishes (api.npmjs.org). Machines download too: builds, mirrors, bots.
  indeed    US job postings index, Indeed Hiring Lab, CC BY 4.0. Revised when the method changes.
  bts       US inbound border crossings by truck and rail container, Bureau of Transportation Statistics, monthly.
  drought   share of the contiguous US in each drought class. Map courtesy of NDMC, via https://droughtmonitor.unl.edu.
"""
from __future__ import annotations

import csv
import io
from datetime import date
from typing import Any, Dict, List, Mapping, Sequence, Tuple

from pydantic import BaseModel

NPM_PACKAGES: Dict[str, str] = {
    "MDB": "mongodb", "DDOG": "dd-trace", "ESTC": "@elastic/elasticsearch", "TWLO": "twilio", "NET": "wrangler",
    "OKTA": "@okta/okta-auth-js", "PD": "@pagerduty/pdjs", "SHOP": "@shopify/shopify-api", "HUBS": "@hubspot/api-client",
    "SNOW": "snowflake-sdk", "FSLY": "fastly", "CRM": "@salesforce/cli", "DOCU": "docusign-esign",
}
TRUCK_RAIL: Tuple[str, ...] = ("ODFL", "JBHT", "KNX", "WERN", "SNDR", "SAIA", "XPO", "UNP", "CSX", "NSC", "CP", "CNI")
FARM: Tuple[str, ...] = ("DE", "AGCO", "CNH", "CF", "NTR", "MOS", "ADM", "BG", "FMC", "CTVA")
BTS_MEASURES: Dict[str, str] = {"Trucks": "trucks", "Truck Containers Loaded": "truck_containers_loaded",
                                "Rail Containers Loaded": "rail_containers_loaded"}
DROUGHT_CLASSES: Tuple[str, ...] = ("D0", "D1", "D2", "D3", "D4")      # each includes the worse ones


class Point(BaseModel):
    series: str
    obs_date: date
    value: float


def parse_npm(payload: Mapping[str, Any], ticker: str) -> List[Point]:
    if "downloads" not in payload:
        raise ValueError(f"npm answer has no downloads: {str(payload)[:120]}")
    return [Point(series=ticker, obs_date=date.fromisoformat(d["day"]), value=float(d["downloads"])) for d in payload["downloads"]]


def parse_indeed(text: str) -> List[Point]:
    reader = csv.DictReader(io.StringIO(text))
    need = {"date", "jobcountry", "indeed_job_postings_index_SA", "variable"}
    if not reader.fieldnames or not need <= set(reader.fieldnames):
        raise ValueError(f"not the Indeed postings file: {text[:80]!r}")
    return [Point(series=r["variable"].replace(" ", "_"), obs_date=date.fromisoformat(r["date"]), value=float(r["indeed_job_postings_index_SA"]))
            for r in reader if r["jobcountry"] == "US" and r["indeed_job_postings_index_SA"]]


def parse_bts(rows: Sequence[Mapping[str, Any]]) -> List[Point]:
    out = [Point(series=BTS_MEASURES[r["measure"]], obs_date=date.fromisoformat(str(r["date"])[:10]), value=float(r["total"]))
           for r in rows if r.get("measure") in BTS_MEASURES]
    if not out:
        raise ValueError("the border-crossing answer holds no known measure")
    return out


def parse_drought(text: str) -> List[Point]:
    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames or not {"MapDate", *DROUGHT_CLASSES} <= set(reader.fieldnames):
        raise ValueError(f"not the drought table: {text[:80]!r}")
    out = []
    for r in reader:
        if r.get("AreaOfInterest", "CONUS") != "CONUS":     # the same request also returns the whole country with Alaska and the rest
            continue
        d = r["MapDate"]
        day = date(int(d[:4]), int(d[4:6]), int(d[6:8]))
        out.extend(Point(series=c, obs_date=day, value=float(r[c])) for c in DROUGHT_CLASSES)
    if not out:
        raise ValueError("the drought table is empty")
    return out


__all__ = ["BTS_MEASURES", "DROUGHT_CLASSES", "FARM", "NPM_PACKAGES", "Point", "TRUCK_RAIL", "parse_bts", "parse_drought", "parse_indeed",
           "parse_npm"]
