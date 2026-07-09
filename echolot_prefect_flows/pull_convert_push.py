"""Combined pull -> convert -> push flow.

This flow orchestrates the four existing flows

1. :func:`echolot_prefect_flows.pull_clone_repo.pull_clone_repo_flow`
2. :func:`echolot_prefect_flows.run_x3ml.run_x3ml_flow`
3. :func:`echolot_prefect_flows.push_rdf_file_to_github_gitlab.push_data_to_repo_flow`
4. :func:`echolot_prefect_flows.push_to_eccch.push_to_eccch_flow`

The settings (``Params``) of the sub-flows are imported and exposed as nested
fields on the combined flow's :class:`Params`, so the whole pipeline can be
configured from a single place. The stages are executed in order:

* the **pull/clone** stage clones a source data repository into a local folder,
* the **x3ml** stage converts the (XML) files found in that repository into RDF
  using a configured X3ML mapping,
* the **push** stage pushes each of the converted RDF files to a configured
  git repository (and optionally opens a PR/MR),
* the **eccch** stage (optional) registers and enriches a Digital Twin in the
  ECHOES ECCCH Knowledge Base for every converted file, using the convert
  stage's output folder as the source of files.
"""

from prefect import flow, get_run_logger
from pydantic import BaseModel, Field

from echolot_prefect_flows.pull_clone_repo import Params as PullCloneRepoParams
from echolot_prefect_flows.pull_clone_repo import pull_clone_repo_flow
from echolot_prefect_flows.push_rdf_file_to_github_gitlab import (
    Params as PushDataToRepoParams,
)
from echolot_prefect_flows.push_rdf_file_to_github_gitlab import push_data_to_repo_flow
from echolot_prefect_flows.push_to_eccch import Params as PushToEccchParams
from echolot_prefect_flows.push_to_eccch import push_to_eccch_flow
from echolot_prefect_flows.run_x3ml import Params as RunX3mlParams
from echolot_prefect_flows.run_x3ml import run_x3ml_flow


class Params(BaseModel):
    """Settings for the combined pull -> convert -> push pipeline.

    The settings of the three sub-flows are exposed as nested objects:

    * ``pull_clone`` -> :class:`echolot_prefect_flows.pull_clone_repo.Params`
    * ``convert`` -> :class:`echolot_prefect_flows.run_x3ml.Params`
    * ``push`` -> :class:`echolot_prefect_flows.push_rdf_file_to_github_gitlab.Params`

    The push stage operates on the local repository cloned by the pull stage,
    so ``push.repo_path`` is filled in automatically with the cloned repo path
    when not set explicitly. Likewise ``push.files`` and ``push.source_root``
    are populated from the conversion result so all converted files are pushed
    in a single commit/branch/PR.

    The optional eccch stage ingests the converted files from the convert
    stage's output folder, so ``eccch.path`` is filled automatically with
    ``convert.output_folder``; only the remaining fields (base_url,
    token_secret, ...) need to be configured. The eccch stage is skipped when
    ``eccch`` is None.
    """

    pull_clone: PullCloneRepoParams = Field(
        default_factory=PullCloneRepoParams,
        description="Settings for the pull/clone (source data) stage.",
    )
    convert: RunX3mlParams = Field(
        ...,
        description="Settings for the X3ML conversion stage.",
    )
    push: PushDataToRepoParams = Field(
        ...,
        description="Settings for the push (converted RDF) stage. "
        "``repo_path``, ``files`` and ``source_root`` are filled automatically "
        "by this flow; only the remaining fields (repo, branch, secrets, ...) "
        "need to be configured.",
    )
    eccch: PushToEccchParams | None = Field(
        None,
        description="Settings for the optional ECCCH Digital Twin stage. "
        "When set, every converted file is registered and enriched in the "
        "ECHOES ECCCH Knowledge Base. ``path`` is filled automatically from the "
        "convert stage's output_folder; configure the remaining fields "
        "(base_url, token_secret, heritage_entity_class, project_uri, ...). "
        "When None (default) this stage is skipped.",
    )


@flow(name="pull-convert-push-flow")
def pull_convert_push_flow(params: Params):
    """Runs the full pull -> convert -> push (-> eccch) pipeline.

    1. Clones the source data repository configured in ``params.pull_clone``.
    2. Converts the cloned files with X3ML using ``params.convert``. The
       cloned repository is used as the conversion ``input_folder`` unless an
       explicit ``input_folder``/``input_files`` was provided.
    3. Pushes each converted RDF file to the repository configured in
       ``params.push`` (and optionally opens a PR/MR).
    4. When ``params.eccch`` is set, registers and enriches a Digital Twin in
       the ECHOES ECCCH Knowledge Base for every converted file, using the
       convert stage's output folder as the source of files.
    """
    logger = get_run_logger()

    # --- Stage 1/4: pull / clone the source data ------------------------
    logger.info("Stage 1/4: pulling / cloning source data repository")
    local_repo_path = pull_clone_repo_flow(params.pull_clone)

    # --- Stage 2/4: convert with X3ML -------------------------------------
    logger.info("Stage 2/4: converting source files with X3ML")
    convert_params = params.convert
    # If no explicit input is configured for the conversion, use the freshly
    # cloned repository as the input folder.
    if not convert_params.input_files and not convert_params.input_folder:
        convert_params = convert_params.model_copy(
            update={"input_folder": local_repo_path}
        )
    conversion_result = run_x3ml_flow(convert_params)
    converted_files = (
        conversion_result.get("converted", [])
        if isinstance(conversion_result, dict)
        else (conversion_result or [])
    )

    if not converted_files:
        logger.warning("No files were converted; skipping the remaining stages.")
        return {
            "cloned_repo": local_repo_path,
            "converted": [],
            "pushed": [],
            "eccch": None,
        }

    # --- Stage 3/4: push the converted RDF files ---------------------------
    logger.info(
        f"Stage 3/4: pushing {len(converted_files)} converted file(s) to the configured repo"
    )
    push_params = params.push.model_copy(
        update={
            # Push into the repo that was cloned in stage 1 (unless an explicit
            # repo_path was configured).
            "repo_path": params.push.repo_path or local_repo_path,
            # Hand over all converted files and the output folder as source root
            # so their relative structure is preserved inside target_folder.
            "files": converted_files,
            "source_root": params.convert.output_folder,
        }
    )
    push_data_to_repo_flow(push_params)

    # --- Stage 4/4: register & enrich Digital Twins in ECCCH ---------------
    eccch_result = None
    if params.eccch is None:
        logger.info("Stage 4/4: eccch stage not configured; skipping.")
    else:
        logger.info(
            f"Stage 4/4: registering & enriching Digital Twins from "
            f"'{params.convert.output_folder}' in ECCCH"
        )
        # Always source the files to push from the convert stage's output folder.
        eccch_params = params.eccch.model_copy(
            update={"path": params.convert.output_folder}
        )
        eccch_result = push_to_eccch_flow(eccch_params)

    logger.info(
        f"Pipeline finished. Cloned {local_repo_path}, converted "
        f"{len(converted_files)} file(s), pushed {len(converted_files)} file(s)"
        + ("" if params.eccch is None else ", enriched via ECCCH.")
    )
    return {
        "cloned_repo": local_repo_path,
        "converted": converted_files,
        "pushed": converted_files,
        "eccch": eccch_result,
    }


if __name__ == "__main__":
    pull_convert_push_flow(
        Params(
            pull_clone=PullCloneRepoParams(
                repo="ECHOLOT-ECCCH/edm2hdto",
                username_secret="gitlab-source-data-user",
                password_secret="gitlab-source-data-password",
                git_provider="github",
                branch="main",
                local_folder="edm2hdto",
            ),
            convert=RunX3mlParams(
                mapping_file="edm2hdto/mappings/Mapping707/Mapping707.x3ml",
                output_folder="output",
                output_format="text/turtle",
                x3ml_jar_path="x3ml-engine-2.2.2-exejar.jar",
                auto_download_jar=True,
                x3ml_version="2.2.2",
                policy_file="edm2hdto/generator-policy.xml",
                input_extensions=[".xml"],
                recursive=True,
            ),
            push=PushDataToRepoParams(
                repo="acdh-ch/pfp/pfp-source-data",
                username_secret="gitlab-source-data-user",
                password_secret="gitlab-source-data-password",
                git_provider="gitlab",
                branch_name="testbranch",
                target_folder="datasets",
                base_branch="main",
            ),
            eccch=PushToEccchParams(
                base_url="https://echoes-kb-api-route-echoes-graphs-production.apps.dcw1.paas.psnc.pl",
                token_secret="egi-token",
                # path is filled automatically from convert.output_folder
            ),
        )
    )
