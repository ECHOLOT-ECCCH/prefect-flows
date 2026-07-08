"""Prefect flow for running files through the X3ML engine.

The X3ML engine (https://github.com/isl/x3ml) transforms XML source records
into RDF using an X3ML mapping definition and (optionally) a generator policy
file. This flow takes a list of input files and/or all files in a folder,
converts each of them with a given mapping file and writes the resulting RDF
files into a configurable output folder.

The X3ML engine is a Java tool. It is invoked through its executable JAR
(``x3ml-engine-<version>-exejar.jar``) which can either be pointed at via
``x3ml_jar_path`` or, if missing, be downloaded automatically from the GitHub
releases (see ``auto_download_jar`` / ``x3ml_version``).
"""

import os
import subprocess
from pathlib import Path
from typing import Literal

import requests
from prefect import flow, get_run_logger, task, unmapped
from pydantic import BaseModel, Field

# Mapping of X3ML output formats to file extensions.
FORMAT_EXTENSIONS = {
    "application/rdf+xml": ".rdf",
    "application/n-triples": ".nt",
    "application/trig": ".trig",
    "text/turtle": ".ttl",
}

# Base URL for the executable JAR published on the GitHub releases.
X3ML_EXEJAR_URL = (
    "https://github.com/isl/x3ml/releases/download/"
    "{version}/x3ml-engine-{version}-exejar.jar"
)


@task(tags=["x3ml"])
def ensure_x3ml_jar(jar_path, auto_download, version):
    """Makes sure the X3ML executable JAR is available.

    If the JAR already exists at ``jar_path`` nothing happens. Otherwise, when
    ``auto_download`` is ``True``, the executable JAR for the requested version
    is downloaded from the GitHub releases. If the JAR is missing and
    ``auto_download`` is ``False`` a ``FileNotFoundError`` is raised.
    """
    logger = get_run_logger()
    jar = Path(jar_path)
    if jar.exists():
        logger.info(f"Using existing X3ML JAR at {jar}")
        return str(jar)
    if not auto_download:
        raise FileNotFoundError(
            f"X3ML JAR not found at {jar} and auto_download_jar is disabled."
        )
    jar.parent.mkdir(parents=True, exist_ok=True)
    url = X3ML_EXEJAR_URL.format(version=version)
    logger.info(f"Downloading X3ML JAR ({version}) from {url} to {jar}")
    res = requests.get(url, stream=True, timeout=60)
    res.raise_for_status()
    with open(jar, "wb") as f:
        for chunk in res.iter_content(chunk_size=8192):
            if chunk:
                f.write(chunk)
    logger.info(f"Downloaded X3ML JAR to {jar}")
    return str(jar)


@task
def collect_input_files(input_files, input_folder, input_extensions, recursive):
    """Collects the list of input files to convert.

    Combines the explicitly given ``input_files`` with all files found in
    ``input_folder`` (matching ``input_extensions``). Duplicates are removed
    while preserving order.
    """
    logger = get_run_logger()
    extensions = tuple(ext.lower() for ext in input_extensions)
    collected = []
    seen = set()

    def add(p):
        p = os.path.abspath(p)
        if p in seen:
            return
        seen.add(p)
        collected.append(p)

    for f in input_files or []:
        if not os.path.exists(f):
            logger.warning(f"Input file does not exist and will be skipped: {f}")
            continue
        add(f)

    if input_folder:
        folder = Path(input_folder)
        if not folder.is_dir():
            raise NotADirectoryError(f"Input folder does not exist: {folder}")
        iterator = folder.rglob("*") if recursive else folder.iterdir()
        for child in iterator:
            if child.is_file() and child.suffix.lower().endswith(extensions):
                add(str(child))

    logger.info(f"Collected {len(collected)} input file(s) to convert")
    return collected


@task(tags=["x3ml"])
def run_x3ml_conversion(
    input_file,
    mapping_file,
    output_file,
    x3ml_jar_path,
    java_path,
    output_format,
    policy_file,
    uuid_test_size,
    terms_file,
    merge_assoc_with_rdf,
    extra_jvm_args,
    overwrite,
    continue_on_error,
):
    """Runs the X3ML engine for a single input file.

    Builds and executes the ``java -jar x3ml-engine-exejar.jar ...`` command
    for one input file, writing the result to ``output_file``.
    """
    logger = get_run_logger()

    if not os.path.exists(mapping_file):
        raise FileNotFoundError(f"Mapping file not found: {mapping_file}")
    if not os.path.exists(input_file):
        raise FileNotFoundError(f"Input file not found: {input_file}")

    if os.path.exists(output_file) and not overwrite:
        logger.info(
            f"Output {output_file} already exists and overwrite is disabled, skipping"
        )
        return output_file

    os.makedirs(os.path.dirname(os.path.abspath(output_file)), exist_ok=True)

    cmd = [java_path, *extra_jvm_args, "-jar", x3ml_jar_path]
    cmd += ["-i", input_file]
    cmd += ["-x", mapping_file]
    cmd += ["-o", output_file]
    cmd += ["-f", output_format]
    if policy_file:
        if not os.path.exists(policy_file):
            raise FileNotFoundError(f"Policy file not found: {policy_file}")
        cmd += ["-p", policy_file]
    if uuid_test_size is not None:
        cmd += ["-u", str(uuid_test_size)]
    if terms_file:
        if not os.path.exists(terms_file):
            raise FileNotFoundError(f"Terms file not found: {terms_file}")
        cmd += ["-t", terms_file]
    if merge_assoc_with_rdf:
        cmd += ["-m"]

    logger.info(f"Running X3ML: {' '.join(cmd)}")
    try:
        res = subprocess.run(
            cmd,
            check=False,
            capture_output=True,
            text=True,
        )
    except FileNotFoundError as e:
        raise FileNotFoundError(
            f"Could not execute '{java_path}'. Is Java installed and on the PATH?"
        ) from e

    if res.returncode != 0:
        msg = (
            f"X3ML failed for {input_file} (exit code {res.returncode}).\n"
            f"STDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}"
        )
        if continue_on_error:
            logger.error(msg)
            return None
        logger.error(msg)
        raise RuntimeError(msg)

    logger.debug(f"X3ML stdout:\n{res.stdout}")
    if res.stderr:
        logger.debug(f"X3ML stderr:\n{res.stderr}")
    logger.info(f"Converted {input_file} -> {output_file}")
    return output_file


def output_path_for(input_file, output_folder, output_format, input_folder=None):
    """Computes the output file path for a given input file.

    When ``input_folder`` is given the relative directory structure of the
    input file (below ``input_folder``) is preserved within ``output_folder``,
    which is handy for recursive folder conversions.
    """
    ext = FORMAT_EXTENSIONS.get(output_format, ".rdf")
    in_path = Path(input_file)
    if input_folder:
        try:
            rel = in_path.relative_to(input_folder)
        except ValueError:
            rel = Path(in_path.name)
        out = Path(output_folder) / rel.with_suffix(ext)
    else:
        out = Path(output_folder) / in_path.with_suffix(ext).name
    return str(out)


class Params(BaseModel):
    mapping_file: str = Field(
        ...,
        description="Path to the X3ML mapping definition file (.x3ml) used for the conversion.",
    )
    output_folder: str = Field(
        ...,
        description="Folder where the converted RDF files are written. Created if it does not exist.",
    )
    input_files: list[str] = Field(
        default_factory=list,
        description="Explicit list of input file paths to convert.",
    )
    input_folder: str | None = Field(
        None,
        description="Folder to scan for input files. All files matching 'input_extensions' are added.",
    )
    input_extensions: list[str] = Field(
        default_factory=lambda: [".xml"],
        description="File extensions to include when scanning 'input_folder' (e.g. ['.xml']).",
    )
    recursive: bool = Field(
        False,
        description="Whether to scan 'input_folder' recursively.",
    )
    policy_file: str | None = Field(
        None,
        description="Path to the X3ML generator policy file. Optional but usually required for real mappings.",
    )
    output_format: Literal[
        "application/rdf+xml",
        "application/n-triples",
        "application/trig",
        "text/turtle",
    ] = Field(
        "text/turtle",
        description="RDF output format. Determines the output file extension.",
    )
    x3ml_jar_path: str = Field(
        "x3ml-engine-exejar.jar",
        description="Path to the X3ML executable JAR (the *-exejar.jar release asset).",
    )
    auto_download_jar: bool = Field(
        False,
        description="If the JAR is missing, download it from the GitHub releases (using 'x3ml_version').",
    )
    x3ml_version: str = Field(
        "2.2.2",
        description="X3ML engine version to download when 'auto_download_jar' is enabled.",
    )
    java_path: str = Field(
        "java",
        description="Path to the Java executable used to run the JAR.",
    )
    extra_jvm_args: list[str] = Field(
        default_factory=lambda: ["-Xmx2048m"],
        description="Extra JVM arguments passed to Java (e.g. memory settings).",
    )
    uuid_test_size: int | None = Field(
        None,
        description="Create a test UUID generator of the given size (-u).",
    )
    terms_file: str | None = Field(
        None,
        description="Path to a SKOS taxonomy file passed with -t.",
    )
    merge_assoc_with_rdf: bool = Field(
        False,
        description="Merge the contents of the association table with the RDF output (-m).",
    )
    overwrite: bool = Field(
        True,
        description="Whether to overwrite existing output files.",
    )
    continue_on_error: bool = Field(
        False,
        description="Whether to continue converting remaining files if a single conversion fails.",
    )


@flow(name="run-x3ml-flow")
def run_x3ml_flow(params: Params):
    """Runs the X3ML engine over a list of files and/or all files in a folder.

    The flow ensures the X3ML JAR is available, collects the input files
    (explicit list plus optionally all files in a folder) and converts each of
    them with the given mapping file, writing the resulting RDF files into the
    configured output folder.
    """
    logger = get_run_logger()

    if not params.input_files and not params.input_folder:
        raise ValueError(
            "No input specified: provide either 'input_files' or 'input_folder'."
        )

    jar = ensure_x3ml_jar(
        params.x3ml_jar_path,
        params.auto_download_jar,
        params.x3ml_version,
    )

    input_files = collect_input_files(
        params.input_files,
        params.input_folder,
        params.input_extensions,
        params.recursive,
    )
    if not input_files:
        logger.warning("No input files to convert")
        return []

    # Compute the corresponding output paths, preserving relative structure
    # when scanning a folder recursively.
    output_files = [
        output_path_for(
            f, params.output_folder, params.output_format, params.input_folder
        )
        for f in input_files
    ]

    # Only input_file/output_file should be iterated by .map(); everything
    # else is a constant per invocation and must be wrapped with unmapped so
    # Prefect does not iterate over list-valued arguments (e.g. extra_jvm_args
    # being splatted character-by-character into the CLI command).
    results = run_x3ml_conversion.map(
        input_file=input_files,
        output_file=output_files,
        mapping_file=unmapped(params.mapping_file),
        x3ml_jar_path=unmapped(jar),
        java_path=unmapped(params.java_path),
        output_format=unmapped(params.output_format),
        policy_file=unmapped(params.policy_file),
        uuid_test_size=unmapped(params.uuid_test_size),
        terms_file=unmapped(params.terms_file),
        merge_assoc_with_rdf=unmapped(params.merge_assoc_with_rdf),
        extra_jvm_args=unmapped(params.extra_jvm_args),
        overwrite=unmapped(params.overwrite),
        continue_on_error=unmapped(params.continue_on_error),
        return_state=True,
    )

    converted = []
    failed = []
    for inp, out, state in zip(input_files, output_files, results):
        if state.is_completed():
            converted.append(out)
        else:
            failed.append(inp)
            logger.error(f"Conversion failed for {inp}: {state.message}")

    logger.info(
        f"Done. Converted {len(converted)} file(s)"
        + (f", {len(failed)} failed" if failed else "")
    )
    return {"converted": converted, "failed": failed}


if __name__ == "__main__":
    run_x3ml_flow(
        Params(
            mapping_file="/home/sennierer/projects/echolot/edm2hdto/mappings/Mapping707/Mapping707.x3ml",
            input_files=[
                "/home/sennierer/projects/echolot/edm2hdto/data/EDM-Sample-100-records/000001-08602-10_02.xml",
                "/home/sennierer/projects/echolot/edm2hdto/data/EDM-Sample-100-records/000100-1084-filmportal_de_node_1223048.xml",
            ],
            output_folder="/home/sennierer/projects/echolot/echolot-prefect-flows/output",
            output_format="text/turtle",
            x3ml_jar_path="x3ml-engine-2.2.2-exejar.jar",
            auto_download_jar=True,
            x3ml_version="2.2.2",
            policy_file="/home/sennierer/projects/echolot/edm2hdto/generator-policy.xml",
        )
    )
