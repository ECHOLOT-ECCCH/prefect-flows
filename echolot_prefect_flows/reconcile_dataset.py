"""Prefect flow for reconciling a dataset of entities against Wikidata.

Each entity is annotated with candidate Wikidata/Wikipedia matches using the
`Wikifier <http://www.wikifier.org/>`_ annotation service. The flow maps the
reconciliation over all entities in parallel and returns one result per entity
containing the ranked matches.

The Wikifier API key is stored in a Prefect ``Secret`` block and looked up by
name via ``params.api_key_secret`` (see :class:`Params`).

This module is self-contained: the Pydantic models (formerly in
``reconciliation/models.py``) and the Wikifier reconciliation algorithm
(formerly in ``reconciliation/algorithms/wikifier.py``) are inlined here so the
flow has no internal dependencies beyond Prefect, Pydantic and the standard
library.
"""

import json
import re
import urllib.parse
import urllib.request

from prefect import flow, get_run_logger, task, unmapped
from prefect.blocks.system import Secret
from pydantic import BaseModel, Field

# --------------------------------------------------------------------------- #
# Models
# --------------------------------------------------------------------------- #


class Entity(BaseModel):
    uri: str
    name: str
    entity_type: str
    identifiers: dict[str, str] = {}
    information: dict[str, str] = {}
    context: str = ""


class ReconciliationMatch(BaseModel):
    url: str
    wikidata_item_id: str | None = None
    title: str
    score: float


class ReconciliationResult(BaseModel):
    matches: list[ReconciliationMatch]


# --------------------------------------------------------------------------- #
# Wikifier reconciliation algorithm
# --------------------------------------------------------------------------- #


def reconcile(entity: Entity, api_key: str) -> ReconciliationResult:
    """Reconcile a single ``entity`` against Wikifier, returning ranked matches."""
    raw = entity.model_dump_json()
    ch_from, ch_to = _find_name_span(raw, entity.name)
    if ch_from is None:
        return ReconciliationResult(matches=[])

    wikifier_response = _wikify(raw, api_key=api_key)

    matches = []
    for ann in wikifier_response.get("annotations", []):
        overlapping = [
            s
            for s in ann.get("support", [])
            if _spans_overlap(s["chFrom"], s["chTo"], ch_from, ch_to)
        ]
        if not overlapping:
            continue
        best = max(overlapping, key=lambda s: s.get("prbConfidence", 0))
        matches.append(
            ReconciliationMatch(
                url=ann["url"],
                wikidata_item_id=ann.get("wikiDataItemId"),
                title=ann["title"],
                score=best["prbConfidence"],
            )
        )

    matches.sort(key=lambda m: m.score, reverse=True)
    return ReconciliationResult(matches=matches)


def _wikify(text: str, api_key: str, lang: str = "en", threshold: float = 0.8) -> dict:
    data = urllib.parse.urlencode(
        [
            ("text", text),
            ("lang", lang),
            ("userKey", api_key),
            ("pageRankSqThreshold", "%g" % threshold),
            ("applyPageRankSqThreshold", "true"),
            ("nTopDfValuesToIgnore", "200"),
            ("nWordsToIgnoreFromList", "200"),
            ("wikiDataClasses", "true"),
            ("wikiDataClassIds", "false"),
            ("support", "true"),
            ("ranges", "false"),
            ("minLinkFrequency", "2"),
            ("includeCosines", "false"),
            ("maxMentionEntropy", "3"),
        ]
    )
    req = urllib.request.Request(
        "http://www.wikifier.org/annotate-article",
        data=data.encode("utf8"),
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=60) as f:
        return json.loads(f.read().decode("utf8"))


def _find_name_span(raw: str, name: str) -> tuple[int, int] | tuple[None, None]:
    m = re.search(r'"name"\s*:\s*"', raw)
    if not m:
        return None, None
    ch_from = m.end()
    return ch_from, ch_from + len(name) - 1


def _spans_overlap(a_from: int, a_to: int, b_from: int, b_to: int) -> bool:
    return a_from <= b_to and b_from <= a_to


# --------------------------------------------------------------------------- #
# Flow
# --------------------------------------------------------------------------- #


class Params(BaseModel):
    entities: list[dict] = Field(
        ...,
        description="Entities to reconcile, each given as a plain dict matching "
        "the :class:`Entity` schema (uri, name, entity_type, ...).",
    )
    api_key_secret: str = Field(
        "wikifier-api-key",
        description="Name of the prefect secret that contains the Wikifier API key.",
    )


@task(log_prints=True)
def reconcile_entity_task(entity_data: dict, api_key: str) -> dict:
    logger = get_run_logger()
    try:
        entity = Entity.model_validate(entity_data)
        result = reconcile(entity, api_key)
        return {"uri": entity.uri, "matches": result.model_dump()["matches"]}
    except Exception as e:
        logger.error("Failed to reconcile %s: %s", entity_data.get("uri"), e)
        return {"uri": entity_data.get("uri"), "matches": [], "error": str(e)}


@flow(name="reconcile-dataset", persist_result=True, log_prints=True)
def reconcile_dataset(params: Params) -> list[dict]:
    """Reconcile a list of entities (given as plain dicts) in parallel."""
    logger = get_run_logger()
    api_key = Secret.load(params.api_key_secret).get()
    logger.info("Reconciling %d entities against Wikifier", len(params.entities))
    futures = reconcile_entity_task.map(params.entities, api_key=unmapped(api_key))
    return [f.result() for f in futures]