import datetime
import os
import shutil
import urllib
from pathlib import Path
from typing import Literal

import git
import requests
from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret
from pydantic import BaseModel, Field


@task(tags=["github"])
def create_pr_github(title, branch, token, repo, base):
    headers = {
        "Accept": "application/vnd.github+json",
        "Authorization": f"Bearer {token}",
    }
    url = f"https://api.github.com/repos/{repo}/pulls"
    form = {"title": title, "head": branch, "base": base}
    res = requests.post(url, headers=headers, json=form)
    return res


@task(tags=["gitlab"])
def create_mr_gitlab(
    title, branch, token, repo, base, gitlab_base_url="https://gitlab.oeaw.ac.at"
):
    logger = get_run_logger()
    headers = {
        "PRIVATE-TOKEN": token,
    }
    url = f"{gitlab_base_url}/api/v4/projects/{urllib.parse.quote_plus(repo)}/merge_requests"
    form = {"title": title, "source_branch": branch, "target_branch": base}
    res = requests.post(url, headers=headers, json=form)

    if res.status_code in [200, 201]:
        mr_url = res.json().get("web_url")
        logger.info(f"Successfully created merge request: {mr_url}")
        return res
    else:
        error_msg = res.json().get("message", "No error message provided")
        logger.error(
            f"Failed to create merge request. Status code: {res.status_code}. Error: {error_msg}"
        )
        logger.debug(f"Full response: {res.text}")
        raise Exception(f"Failed to create merge request: {error_msg}")


@task(tags=["git"])
def push_files_to_repo(
    repo_path,
    files,
    target_folder,
    source_root,
    branch_name,
    base_branch,
    commit_message,
    remote,
):
    """Commits and pushes all given files to an existing local repository.

    The repository at ``repo_path`` is expected to already exist (e.g. cloned by
    a previous stage). A feature branch is created off ``base_branch``, the
    given ``files`` are copied into the repo under ``target_folder`` (preserving
    their relative structure below ``source_root`` when provided), all changes
    are staged with ``git add -A`` and committed in a single commit, and the
    branch is pushed to ``origin``.

    Args:
        repo_path (str): Path to an existing local git repository.
        files (list[str]): Local file paths to copy into the repo and commit.
        target_folder (str): Folder (relative to the repo root) to place the
            files in. Created if it does not exist.
        source_root (str | None): When set, the relative path of each file below
            ``source_root`` is preserved inside ``target_folder``. When ``None``
            only the file name is used.
        branch_name (str): Name of the feature branch to create and push.
        base_branch (str | None): Branch to base the feature branch on. When
            ``None`` the current branch/HEAD of the existing repo is used.
        commit_message (str): Commit message to use.
        remote (str): Remote URL (including credentials) used for pushing.

    Returns:
        bool: ``True`` if a commit was created and pushed, ``False`` if there
        was nothing to commit.
    """
    logger = get_run_logger()
    repo = git.Repo(repo_path)

    # Make sure the configured remote URL carries the credentials needed to push.
    try:
        origin = repo.remote(name="origin")
        origin.set_url(remote)
    except ValueError:
        origin = repo.create_remote("origin", remote)

    # Base the feature branch on the configured base branch, if any.
    if base_branch:
        # Ensure the base branch exists locally; try to track it from origin
        # when it is not present yet.
        if base_branch not in [h.name for h in repo.heads]:
            try:
                repo.git.fetch("origin", base_branch)
                repo.git.checkout("-b", base_branch, f"origin/{base_branch}")
            except git.GitCommandError:
                logger.warning(
                    f"Could not find base branch '{base_branch}'; staying on "
                    f"current HEAD {repo.active_branch.name if not repo.head.is_detached else 'detached'}."
                )
        else:
            repo.git.checkout(base_branch)

    # Create (and switch to) the feature branch.
    if branch_name in [h.name for h in repo.heads]:
        repo.git.checkout(branch_name)
    else:
        repo.git.checkout("-b", branch_name)

    # Copy the files into the repo, preserving relative structure when a
    # source_root is given.
    repo_root = Path(repo_path)
    target_root = repo_root / target_folder if target_folder else repo_root
    copied = []
    for file_path in files or []:
        src = Path(file_path)
        if not src.is_file():
            logger.warning(f"File does not exist and will be skipped: {src}")
            continue
        if source_root:
            try:
                rel = src.relative_to(source_root)
            except ValueError:
                rel = Path(src.name)
        else:
            rel = Path(src.name)
        dest = target_root / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, dest)
        copied.append(dest.relative_to(repo_root).as_posix())

    if not copied:
        logger.warning("No files to add; nothing to commit.")
        return False

    # Stage all changes (new, modified and removed files) in one go.
    repo.git.add("-A")
    staged = repo.index.diff("HEAD") if not repo.head.is_detached else repo.index.diff(None)
    if not staged:
        logger.info("No changes to commit.")
        return False

    repo.index.commit(commit_message)
    logger.info(f"Committed {len(copied)} file(s) to branch '{branch_name}'")

    origin.push(refspec=f"{branch_name}:{branch_name}")
    logger.info(f"Pushed branch '{branch_name}' to origin")
    return True


class Params(BaseModel):
    repo_path: str | None = Field(
        None,
        description="Path to an existing local git repository to commit and push to. "
        "The repo is expected to already be cloned/checked out (e.g. by a previous stage). "
        "When None, an orchestrating flow is expected to set this.",
    )
    files: list[str] = Field(
        default_factory=list,
        description="Local file paths to copy into the repo and commit. "
        "Set automatically by orchestrating flows.",
    )
    target_folder: str = Field(
        "datasets",
        description="Folder (relative to the repo root) to place the files in. "
        "Created if it does not exist.",
    )
    source_root: str | None = Field(
        None,
        description="When set, the relative path of each file below this folder is "
        "preserved inside 'target_folder'. When None only the file name is used.",
    )
    branch_name: str = Field(
        ...,
        description="Branch name to use, auto-generated if not set",
    )
    branch_name_add_date: bool = Field(
        False, description="Whether to add the current date to the branch name"
    )
    commit_message: str = Field(
        "Updates data to latest",
        alias="Commit Message",
        description="Message used for the commit.",
    )
    auto_pr: bool = Field(True, description="Whether to automatically add a PR/MR")
    base_branch: str = Field(
        "main",
        description="Base branch to create the feature branch from and to open the PR/MR against.",
    )
    repo: str = Field(
        "intavia/source-data",
        description="Repository in the format 'OWNER/{GROUP}/REPO'. Used for PR/MR creation.",
    )
    username_secret: str = Field(
        "github-username",
        description="Name of the prefect secret that contains the username",
    )
    password_secret: str = Field(
        "github-password",
        description="Name of the prefect secret that contains the password. Use tokens instead of your personal password.",
    )
    git_provider: Literal["gitlab", "github"] = Field(
        "gitlab",
        description="The git-provider to use. Options are 'gitlab' and 'github'.",
    )
    gitlab_base_url: str = Field(
        "https://gitlab.oeaw.ac.at",
        description="Base URL of the GitLab instance (used when git_provider is 'gitlab').",
    )


@flow()
def push_data_to_repo_flow(params: Params):
    username = Secret.load(params.username_secret).get()
    password = Secret.load(params.password_secret).get()
    if params.git_provider == "github":
        remote = f"https://{username}:{password}@github.com/{params.repo}.git"
    elif params.git_provider == "gitlab":
        gitlab_netloc = urllib.parse.urlparse(params.gitlab_base_url).netloc
        remote = f"https://{username}:{password}@{gitlab_netloc}/{params.repo}.git"
    commit_message = f"feat: {params.commit_message}"
    if params.branch_name_add_date:
        branch_name = (
            f"{params.branch_name}-{datetime.datetime.now().strftime('%d-%m-%Y')}"
        )
    else:
        branch_name = params.branch_name

    res = push_files_to_repo(
        repo_path=params.repo_path,
        files=params.files,
        target_folder=params.target_folder,
        source_root=params.source_root,
        branch_name=branch_name,
        base_branch=params.base_branch,
        commit_message=commit_message,
        remote=remote,
    )

    if res and params.auto_pr and params.git_provider == "github":
        create_pr_github(
            f"add new data from {branch_name}",
            branch_name,
            password,
            params.repo,
            params.base_branch,
        )
    elif res and params.auto_pr and params.git_provider == "gitlab":
        create_mr_gitlab(
            f"add new data from {branch_name}",
            branch_name,
            password,
            params.repo,
            params.base_branch,
            params.gitlab_base_url,
        )


if __name__ == "__main__":
    push_data_to_repo_flow(
        Params(
            repo_path="source-data",
            repo="acdh-ch/pfp/pfp-source-data",
            username_secret="gitlab-source-data-user",
            password_secret="gitlab-source-data-password",
            git_provider="gitlab",
            branch_name="testbranch_3",
            files=["../testdata/apis_data.ttl"],
            target_folder="datasets",
        )
    )