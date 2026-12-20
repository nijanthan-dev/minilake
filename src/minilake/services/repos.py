"""Git folders (`/api/2.0/repos`): a workspace folder with the files of a Git repository.

The files are real: MiniLake gets them from the address that the client gives, with the token of
`/api/2.0/git-credentials` for that provider. Nothing here commits or pushes.
"""

import asyncio
import re
import shutil
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Body, Query

from minilake import git_folders
from minilake.config import settings
from minilake.services import workspace
from minilake.services.identity import USER_NAME
from minilake.services.paging import Page
from minilake.services.records import Record, Records, conflict, invalid

router = APIRouter(prefix="/api/2.0/repos", tags=["repos"])

_state: Dict[str, Dict[str, Record]] = {"repos": {}}
_repos = Records(_state, "repos", "Git folder", key="id")
_lock = asyncio.Lock()

_PROVIDERS = {
    name.lower(): name
    for name in (
        "gitHub",
        "bitbucketCloud",
        "gitLab",
        "azureDevOpsServices",
        "gitHubEnterprise",
        "bitbucketServer",
        "gitLabEnterpriseEdition",
        "awsCodeCommit",
    )
}
_HOSTS = {
    "github.com": "gitHub",
    "gitlab.com": "gitLab",
    "bitbucket.org": "bitbucketCloud",
    "dev.azure.com": "azureDevOpsServices",
}


def provider_of(url: str, provider: Optional[str]) -> str:
    """The provider, with its correct letters. Only the well-known addresses say it themselves."""
    if provider:
        if provider.lower() not in _PROVIDERS:
            raise invalid(f"provider is one of {', '.join(_PROVIDERS.values())}, not '{provider}'")
        return _PROVIDERS[provider.lower()]
    found = _HOSTS.get(url.split("/")[2].lower())
    if found is None:
        raise invalid(f"provider is required for {url}")
    return found


def credential_for(provider: str, credential_id: Optional[int] = None) -> Optional[Record]:
    """The Git login to use: the one with this ID, the default of the provider, or its first one."""
    from minilake.services import workspace_admin

    saved = workspace_admin._state["credentials"]
    if credential_id is not None:
        found = next((c for key, c in saved.items() if int(key) == int(credential_id)), None)
        if found is None:
            raise invalid(f"Git credential {credential_id} does not exist")
        return found
    matching = [c for c in saved.values() if str(c.get("git_provider", "")).lower() == provider.lower()]
    return next((c for c in matching if c.get("is_default_for_provider")), matching[0] if matching else None)


def _patterns(body: Record, before: Optional[List[str]] = None) -> Optional[List[str]]:
    sparse = body.get("sparse_checkout")
    if sparse is None:
        return before
    patterns = sparse.get("patterns") or []
    if any(not isinstance(p, str) or not p.strip("/") or ".." in p.split("/") for p in patterns):
        raise invalid("sparse_checkout.patterns is a list of folders")
    return patterns or None


def _view(repo: Record) -> Record:
    shown = {key: repo.get(key) for key in ("id", "path", "url", "provider", "branch", "head_commit_id")}
    if repo.get("patterns"):
        shown["sparse_checkout"] = {"patterns": repo["patterns"]}
    return {key: value for key, value in shown.items() if value is not None}


def _store_files(repo: Record, checkout: git_folders.Checkout, patterns: Optional[List[str]], discard: bool) -> Record:
    """Blocking: put the files of the new commit in the folder, and return the changed record."""
    name = str(repo["id"])
    folder = workspace._resolve(repo["path"])
    before = (
        git_folders.files_of(name, repo["head_commit_id"], repo.get("patterns")) if repo.get("head_commit_id") else {}
    )
    after = git_folders.files_of(name, checkout.commit, patterns)
    git_folders.write(name, folder, before, after, discard)
    return repo | {"head_commit_id": checkout.commit, "branch": checkout.branch, "patterns": patterns}


@router.post("", response_model=None)
async def create_repo(body: Record = Body(...)) -> Record:
    """Clone a repository into the workspace. Without a path, below `/Repos/<user>`."""
    url = git_folders.check_url(body.get("url"))
    provider = provider_of(url, body.get("provider"))
    repository = re.sub(r"\.git$", "", url.rpartition("/")[2])
    path = workspace._normalize(body.get("path") or f"/Repos/{USER_NAME}/{repository}")
    if len(path.strip("/").split("/")) < 2:
        raise invalid("The path of a Git folder is for example /Repos/<user>/<name>")
    async with _lock:
        if any(file.exists() for file in workspace.workspace_candidates(path)):
            raise conflict(f"Path '{path}' already exists.", code="RESOURCE_ALREADY_EXISTS")
        repo = {"id": workspace._next_id(), "path": path, "url": url, "provider": provider}
        credential = credential_for(provider, body.get("git_credential_id"))
        try:
            checkout = await asyncio.to_thread(git_folders.fetch, str(repo["id"]), url, provider, credential)
            repo = await asyncio.to_thread(_store_files, repo, checkout, _patterns(body), True)
        except Exception:
            git_folders.forget(str(repo["id"]))
            raise
        workspace.mark_git_folder(path, repo["id"])
        return _view(_repos.add(repo))


def _existing() -> List[Record]:
    """The Git folders that still have a folder. Somebody can delete it with the Workspace API."""
    _repos.remove_where(lambda repo: not workspace._resolve(repo["path"]).is_dir())
    return _repos.all()


@router.get("", response_model=None)
async def list_repos(path_prefix: Optional[str] = None, next_page_token: Optional[str] = Query(None)) -> Record:
    prefix = (path_prefix or "").rstrip("/").removeprefix("/Workspace") or "/Repos"
    found = [repo for repo in _existing() if repo["path"].removeprefix("/Workspace").startswith(prefix)]
    return Page(page_size=20, page_token=next_page_token).of("repos", map(_view, found))


def _repo(repo_id: int) -> Record:
    _existing()
    return _repos.get(repo_id)


@router.get("/{repo_id}", response_model=None)
async def get_repo(repo_id: int) -> Record:
    return _view(_repo(repo_id))


@router.patch("/{repo_id}", response_model=None)
async def update_repo(repo_id: int, body: Record = Body(...)) -> Record:
    """Check out a branch or a tag, at its newest commit."""
    branch, tag = body.get("branch"), body.get("tag")
    if branch and tag:
        raise invalid("Send branch or tag, not both")
    async with _lock:
        repo = _repo(repo_id)
        patterns = _patterns(body, repo.get("patterns"))
        if not branch and not tag and "sparse_checkout" not in body:
            raise invalid("Send the branch or the tag to check out")
        credential = credential_for(repo["provider"], body.get("git_credential_id"))
        if branch or tag:
            checkout = await asyncio.to_thread(
                git_folders.fetch, str(repo_id), repo["url"], repo["provider"], credential, branch, tag
            )
        else:
            checkout = git_folders.Checkout(repo["head_commit_id"], repo.get("branch"))
        discard = bool(body.get("dangerously_force_discard_all"))
        _repos.put(await asyncio.to_thread(_store_files, repo, checkout, patterns, discard))
        return {}


@router.delete("/{repo_id}", response_model=None)
async def delete_repo(repo_id: int) -> Record:
    async with _lock:
        repo = _repos.remove(repo_id)
        git_folders.forget(str(repo_id))
        workspace.forget_folder(repo["path"])
        return {}


# Jobs with a `git_source`


async def job_folder(source: Dict[str, Any]) -> tuple[str, Record]:
    """Get the files for a job. Returns their workspace folder, and the `git_snapshot` of the run.

    Every run of the same commit uses the same folder, so a job must not write there.
    """
    url = git_folders.check_url(source.get("git_url"))
    provider = provider_of(url, source.get("git_provider"))
    refs = {key: source[f"git_{key}"] for key in ("branch", "tag", "commit") if source.get(f"git_{key}")}
    if len(refs) > 1:
        raise invalid("git_source has one of git_branch, git_tag and git_commit")
    patterns = _patterns(source)
    key = git_folders.source_key(url + "\n".join(["", *(patterns or [])]))
    async with _lock:
        checkout = await asyncio.to_thread(
            lambda: git_folders.fetch(f"job-{key}", url, provider, credential_for(provider), **refs)
        )
        path = f"/Repos/.internal/{key}_commits/{checkout.commit}"
        folder = workspace._resolve(path)
        if not folder.exists():
            unfinished = folder.with_name(f"{checkout.commit}.unfinished")
            files = await asyncio.to_thread(git_folders.files_of, f"job-{key}", checkout.commit, patterns)
            await asyncio.to_thread(git_folders.write, f"job-{key}", unfinished, {}, files, True)
            unfinished.rename(folder)
    return path, {"used_commit": checkout.commit}


async def reset() -> None:
    _state["repos"] = {}
    shutil.rmtree(settings.data_dir / "git", ignore_errors=True)
