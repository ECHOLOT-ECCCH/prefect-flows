"""Push RDF files to the ECHOES ECCCH Knowledge Base (EKBM) API.

This flow iterates over a folder of RDF files (or a single file) and pushes each
file to the ECHOES ECCCH Knowledge Base Manager API. For every file it:

1. Extracts the single instance of a configurable heritage-entity class from the
   RDF graph (default ``HC4_Intangible_Heritage_Entity``). Files with zero or
   more than one such instance are skipped with a warning.
2. Registers a Digital Twin via ``POST /hdt/register`` using the extracted URI
   as ``heritageEntityUri`` and a configurable ``projectUri``.
3. Enriches the freshly registered Digital Twin with the file content via
   ``POST /hdt/enrich`` (multipart/form-data) using the ``dtUri`` returned by
   the registration step as ``digitalTwinUri``.

Authentication is performed with an EGI Check-in JWT bearer token, loaded from a
Prefect Secret (the ``EGI_Auth`` security scheme of the API).
"""

from pathlib import Path

import rdflib
import requests
from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret
from pydantic import BaseModel, Field
from rdflib.namespace import RDF

# File extension -> RDF content type mapping. Covers all content types the
# /hdt/enrich endpoint accepts (see its ``contentType`` enum). The inverse of
# the FORMAT_EXTENSIONS used in run_x3ml, extended with the remaining formats.
EXTENSION_CONTENT_TYPES = {
    ".ttl": "text/turtle",
    ".rdf": "application/rdf+xml",
    ".xml": "application/rdf+xml",
    ".nt": "application/n-triples",
    ".nq": "application/n-quads",
    ".trig": "application/trig",
    ".json": "application/ld+json",
    ".jsonld": "application/ld+json",
    ".thrift": "application/rdf+thrift",
    ".protobuf": "application/rdf+protobuf",
    ".rj": "application/rdf+json",
    ".trix": "application/trix+xml",
}


class Params(BaseModel):
    """Settings for the push-to-ECCCH flow."""

    base_url: str = Field(
        ...,
        description="Base URL of the ECCCH Knowledge Base API, e.g. "
        "'https://echoes-kb-api-route-echoes-graphs-production.apps.dcw1.paas.psnc.pl'.",
    )
    path: str = Field(
        "",
        description="A folder (walked for RDF files) or a single file to upload. "
        "Required when running this flow standalone; the combined "
        "pull-convert-push flow fills this automatically from the convert "
        "stage's output_folder.",
    )
    heritage_entity_class: str = Field(
        "http://isl.ics.forth.gr/ontology/echoes/HC4_Intangible_Heritage_Entity",
        description="RDF class whose single subject URI is extracted from each "
        "file and used as `heritageEntityUri` in /hdt/register. Files with zero "
        "or more than one instance of this class are skipped with a warning.",
    )
    project_uri: str = Field(
        "http://echoes-eccch.eu/project/ECHOES",
        description="`projectUri` sent to /hdt/register.",
    )
    token_secret: str = Field(
        "egi-token",
        description="Name of the Prefect Secret holding the EGI Check-in JWT "
        "bearer token (used for the API's EGI_Auth scheme).",
    )
    file_extensions: list[str] = Field(
        default_factory=lambda: [".ttl"],
        description="Which files to pick up when `path` is a folder (case-insensitive).",
    )
    recursive: bool = Field(
        True,
        description="Whether to walk subfolders when `path` is a folder.",
    )
    content_type_overrides: dict[str, str] = Field(
        default_factory=dict,
        description="Optional per-extension overrides mapping a file extension "
        "(e.g. '.ttl') to an RDF content type. Takes precedence over the built-in "
        "extension->content-type mapping.",
    )
    fail_fast: bool = Field(
        False,
        description="If True, the first per-file error stops the flow. If False "
        "(default), errors are logged and the flow continues with the next file.",
    )
    verify_tls: bool = Field(
        True,
        description="Whether to verify TLS certificates for the ECCCH API requests.",
    )
    triplestore_id: str | None = Field(
        None, decription="Triplestore to use for the enrich step"
    )


@task(tags=["eccch"])
def collect_files(path: str, file_extensions: list[str], recursive: bool) -> list[str]:
    """Return the list of RDF files to process.

    If ``path`` points to a file it is returned as-is. If it points to a folder
    its contents are walked (recursively when ``recursive``) and files matching
    one of ``file_extensions`` (case-insensitive) are returned, sorted for
    deterministic ordering.
    """
    logger = get_run_logger()
    p = Path(path)
    if not p.exists():
        raise FileNotFoundError(f"Path does not exist: {path}")

    if p.is_file():
        logger.info(f"Input is a single file: {p}")
        return [str(p)]

    exts = {e.lower() for e in file_extensions}
    if recursive:
        found = [f for f in p.rglob("*") if f.is_file() and f.suffix.lower() in exts]
    else:
        found = [f for f in p.iterdir() if f.is_file() and f.suffix.lower() in exts]
    found.sort()
    logger.info(f"Found {len(found)} file(s) under {path} (recursive={recursive}).")
    return [str(f) for f in found]


@task(tags=["eccch", "rdf"])
def extract_heritage_entity_uri(
    file_path: str, heritage_entity_class: str
) -> str | None:
    """Extract the single instance of ``heritage_entity_class`` from a file.

    Returns the subject URI when exactly one instance is found, ``None`` when
    zero or more than one instance is found (in which case a warning is logged).
    """
    logger = get_run_logger()
    graph = rdflib.Graph()
    try:
        graph.parse(file_path)
    except Exception as exc:  # noqa: BLE001 - parsing errors are surfaced per file
        logger.warning(f"Could not parse '{file_path}' as RDF: {exc}. Skipping.")
        return None

    cls = rdflib.URIRef(heritage_entity_class)
    subjects = list(graph.subjects(RDF.type, cls))
    # Deduplicate while preserving determinism.
    subjects = list(dict.fromkeys(subjects))

    if len(subjects) == 0:
        logger.warning(
            f"No instance of <{heritage_entity_class}> found in '{file_path}'. "
            "Skipping file."
        )
        return None
    if len(subjects) > 1:
        logger.warning(
            f"Found {len(subjects)} instances of <{heritage_entity_class}> in "
            f"'{file_path}' (expected exactly one). Skipping file."
        )
        return None

    return str(subjects[0])


@task(tags=["eccch", "http"])
def register_digital_twin(
    base_url: str,
    heritage_entity_uri: str,
    project_uri: str,
    token: str,
    verify_tls: bool,
) -> str:
    """Register a Digital Twin via POST /hdt/register.

    Returns the ``dtUri`` of the freshly registered Digital Twin.
    """
    logger = get_run_logger()
    url = f"{base_url.rstrip('/')}/hdt/register"
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    }
    params = {
        "heritageEntityUri": heritage_entity_uri,
        "projectUri": project_uri,
    }
    logger.info(
        f"Registering Digital Twin for heritage entity <{heritage_entity_uri}> "
        f"(project <{project_uri}>) ..."
    )
    res = requests.post(
        url, headers=headers, params=params, timeout=60, verify=verify_tls
    )
    if not res.ok:
        raise RuntimeError(
            f"/hdt/register failed for <{heritage_entity_uri}>: "
            f"HTTP {res.status_code} - {res.text}"
        )
    payload = res.json()
    if not payload.get("succeed", False):
        raise RuntimeError(
            f"/hdt/register reported failure for <{heritage_entity_uri}>: "
            f"{payload.get('message', payload)}"
        )
    dt_uri = payload.get("dtUri")
    if not dt_uri:
        raise RuntimeError(
            f"/hdt/register returned no dtUri for <{heritage_entity_uri}>: {payload}"
        )
    logger.info(f"Registered Digital Twin: <{dt_uri}>")
    return dt_uri


@task(tags=["eccch", "http"])
def enrich_digital_twin(
    base_url: str,
    digital_twin_uri: str,
    file_path: str,
    content_type: str,
    token: str,
    verify_tls: bool,
    triplestore_id: str | None = None,
) -> str:
    """Enrich a Digital Twin with an RDF file via POST /hdt/enrich.

    Returns the ``namedGraph`` URI created for the imported content.
    """
    logger = get_run_logger()
    url = f"{base_url.rstrip('/')}/hdt/enrich"
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    }
    data = {
        "digitalTwinUri": digital_twin_uri,
        "contentType": content_type,
    }
    if triplestore_id is not None:
        data["triplestoreId"] = triplestore_id
    logger.info(
        f"Enriching Digital Twin <{digital_twin_uri}> with '{file_path}' "
        f"(content type '{content_type}') ..."
    )
    with open(file_path, "rb") as fh:
        files = {"file": (Path(file_path).name, fh, content_type)}
        res = requests.post(
            url,
            headers=headers,
            data=data,
            files=files,
            timeout=300,
            verify=verify_tls,
        )
    if not res.ok:
        raise RuntimeError(
            f"/hdt/enrich failed for <{digital_twin_uri}>: "
            f"HTTP {res.status_code} - {res.text}"
        )
    payload = res.json()
    if not payload.get("succeed", False):
        raise RuntimeError(
            f"/hdt/enrich reported failure for <{digital_twin_uri}>: "
            f"{payload.get('message', payload)}"
        )
    named_graph = payload.get("namedGraph")
    logger.info(
        f"Enriched Digital Twin <{digital_twin_uri}>; named graph: <{named_graph}>"
    )
    return named_graph


def _content_type_for(file_path: str, overrides: dict[str, str]) -> str:
    """Resolve the RDF content type for a file from its extension."""
    ext = Path(file_path).suffix.lower()
    if ext in {k.lower() for k in overrides}:
        # Case-insensitive override lookup.
        for k, v in overrides.items():
            if k.lower() == ext:
                return v
    content_type = EXTENSION_CONTENT_TYPES.get(ext)
    if content_type is None:
        raise ValueError(
            f"Unknown RDF file extension '{ext}' for '{file_path}'. Add it to "
            "`content_type_overrides` or use one of: "
            f"{', '.join(sorted(EXTENSION_CONTENT_TYPES))}."
        )
    return content_type


@flow(name="push-to-eccch-flow")
def push_to_eccch_flow(params: Params):
    """Push a folder of RDF files (or a single file) to the ECCCH Knowledge Base.

    For every file the flow extracts the single heritage-entity instance,
    registers a Digital Twin (``/hdt/register``) and enriches it with the file
    content (``/hdt/enrich``). Files with zero or more than one instance of the
    configured heritage-entity class are skipped with a warning. Per-file errors
    are logged and (by default) do not stop the flow; set ``fail_fast`` to abort
    on the first error.
    """
    if not params.path:
        raise ValueError("'path' must be set (a folder or a single file to upload).")
    logger = get_run_logger()
    token = Secret.load(params.token_secret).get()

    files = collect_files(params.path, params.file_extensions, params.recursive)
    if not files:
        logger.warning("No files to process.")
        return {"processed": 0, "skipped": 0, "failed": 0, "results": []}

    results: list[dict] = []
    processed = 0
    skipped = 0
    failed = 0

    for file_path in files:
        logger.info(f"--- Processing '{file_path}' ---")
        try:
            heritage_entity_uri = extract_heritage_entity_uri(
                file_path, params.heritage_entity_class
            )
            if heritage_entity_uri is None:
                skipped += 1
                continue

            content_type = _content_type_for(file_path, params.content_type_overrides)

            dt_uri = register_digital_twin(
                params.base_url,
                heritage_entity_uri,
                params.project_uri,
                token,
                params.verify_tls,
            )
            named_graph = enrich_digital_twin(
                params.base_url,
                dt_uri,
                file_path,
                content_type,
                token,
                params.verify_tls,
                params.triplestore_id,
            )
            results.append(
                {
                    "file": file_path,
                    "heritageEntityUri": heritage_entity_uri,
                    "dtUri": dt_uri,
                    "namedGraph": named_graph,
                }
            )
            processed += 1
        except Exception as exc:  # noqa: BLE001 - per-file errors are handled below
            failed += 1
            logger.error(f"Failed to process '{file_path}': {exc}")
            if params.fail_fast:
                logger.error("fail_fast is set; aborting the flow.")
                raise

    logger.info(
        f"Done. Processed {processed}, skipped {skipped}, failed {failed} of "
        f"{len(files)} file(s)."
    )
    return {
        "processed": processed,
        "skipped": skipped,
        "failed": failed,
        "results": results,
    }


if __name__ == "__main__":
    push_to_eccch_flow(
        Params(
            base_url="https://echoes-kb-api-route-echoes-graphs-production.apps.dcw1.paas.psnc.pl",
            path="output",
            token_secret="egi-token",
            heritage_entity_class="http://isl.ics.forth.gr/ontology/echoes/HC4_Intangible_Heritage_Entity",
            project_uri="http://echoes-eccch.eu/project/ECHOES",
        )
    )
