import os
import shutil
import urllib
from typing import Literal

import git
from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret
from pydantic import BaseModel, Field


@task(tags=["git"])
def clone_repo(
    remote,
    local_folder,
    branch=None,
    force=True,
):
    """Clones a remote repository to a local folder.

    Args:
        remote (str): The remote URL (including credentials) to clone from.
        local_folder (str): Local folder to clone the repo to.
        branch (str, optional): Branch to checkout after cloning. Defaults to the repo's default branch.
        force (bool): Whether to delete the local folder if it already exists.

    Returns:
        str: The absolute path of the cloned repository.
    """
    logger = get_run_logger()
    full_local_path = os.path.join(os.getcwd(), local_folder)
    if os.path.exists(full_local_path) and force:
        logger.info(f"Removing existing folder {full_local_path}")
        shutil.rmtree(full_local_path)
    logger.info(f"Cloning {remote.split('@')[-1]} to {full_local_path}")
    if branch:
        repo = git.Repo.clone_from(remote, full_local_path, branch=branch)
    else:
        repo = git.Repo.clone_from(remote, full_local_path)
    return full_local_path


class Params(BaseModel):
    repo: str = Field(
        ...,
        description="Repository in the format 'OWNER/{GROUP}/REPO'",
    )
    branch: str = Field(
        None,
        description="Branch to clone/checkout. Defaults to the repository's default branch.",
    )
    username_secret: str = Field(
        "gitlab-source-data-user",
        description="Name of the prefect secret that contains the username",
    )
    password_secret: str = Field(
        "gitlab-source-data-password",
        description="Name of the prefect secret that contains the password/token.",
    )
    local_folder: str = Field(
        "source-data",
        description="Local folder to clone the repo to (relative to the current working directory)",
    )
    force: bool = Field(
        True,
        description="Whether to delete the local folder if it already exists",
    )
    git_provider: Literal["gitlab", "github"] = Field(
        "gitlab",
        description="The git-provider to use. Options are 'gitlab' and 'github'.",
    )
    gitlab_base_url: str = Field(
        "https://gitlab.oeaw.ac.at",
        description="Base URL of the GitLab instance (used when git_provider is 'gitlab').",
    )
    github_base_url: str = Field(
        "https://github.com",
        description="Base URL of the GitHub instance (used when git_provider is 'github').",
    )


@flow()
def pull_clone_repo_flow(params: Params):
    logger = get_run_logger()
    username = Secret.load(params.username_secret).get()
    password = Secret.load(params.password_secret).get()

    if params.git_provider == "github":
        github_netloc = urllib.parse.urlparse(params.github_base_url).netloc
        remote = f"https://{username}:{password}@{github_netloc}/{params.repo}.git"
    elif params.git_provider == "gitlab":
        gitlab_netloc = urllib.parse.urlparse(params.gitlab_base_url).netloc
        remote = f"https://{username}:{password}@{gitlab_netloc}/{params.repo}.git"
    else:
        raise ValueError(f"Unsupported git_provider: {params.git_provider}")

    logger.info(f"Cloning repository {params.repo} (provider: {params.git_provider})")
    local_path = clone_repo(
        remote=remote,
        local_folder=params.local_folder,
        branch=params.branch,
        force=params.force,
    )
    logger.info(f"Repository cloned to {local_path}")
    return local_path


if __name__ == "__main__":
    pull_clone_repo_flow(
        Params(
            repo="acdh-ch/pfp/pfp-source-data",
            username_secret="gitlab-source-data-user",
            password_secret="gitlab-source-data-password",
            git_provider="gitlab",
            branch="main",
        )
    )