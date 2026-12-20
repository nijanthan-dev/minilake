"""Files of a Git repository in the workspace: for the Repos API, and for jobs with a `git_source`.

The Git data stays in `<data folder>/git`, and the workspace folder has only the files, as on
Databricks. `dulwich` is Git in Python, so MiniLake needs no `git` program. It reads no Git
settings or passwords of this machine.
"""

import fnmatch
import hashlib
import logging
import os
import re
import shutil
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from dulwich.client import HTTPUnauthorized, Urllib3HttpGitClient
from dulwich.errors import GitProtocolError, HangupException, NotGitRepository
from dulwich.index import validate_path
from dulwich.object_store import iter_tree_contents
from dulwich.objects import S_ISGITLINK, Blob, Commit, Tag
from dulwich.repo import Repo
from urllib3.exceptions import HTTPError

from minilake.config import settings
from minilake.errors import DatabricksError

logger = logging.getLogger(__name__)

_TIMEOUT_SECONDS = 60
_SHA = re.compile(r"[0-9a-f]{40}")
# The user name that a provider wants together with a token.
_TOKEN_USERS = {"gitLab": "oauth2", "gitLabEnterpriseEdition": "oauth2", "bitbucketCloud": "x-token-auth"}

# path -> (mode, id of the content)
Files = Dict[str, Tuple[int, bytes]]


@dataclass
class Checkout:
    """What a folder shows. `branch` is None when it shows a tag or a commit."""

    commit: str
    branch: Optional[str] = None


def _bad(message: str) -> DatabricksError:
    return DatabricksError("INVALID_PARAMETER_VALUE", message)


def check_url(url: Optional[str]) -> str:
    """The address of a repository, or an error. A password in an address would come back in answers."""
    if not url or not re.match(r"https?://[^/\s]+/\S", url):
        raise _bad("The URL of a Git repository must start with https:// or http://")
    if "@" in url.split("/")[2]:
        raise _bad("Do not put a user or a password in the URL. Save it with /api/2.0/git-credentials")
    return url.rstrip("/")


def _store(name: str) -> Repo:
    folder = settings.data_dir / "git" / name
    try:
        return Repo(str(folder))
    except NotGitRepository:
        folder.mkdir(parents=True, exist_ok=True)
        return Repo.init_bare(str(folder))


def forget(name: str) -> None:
    shutil.rmtree(settings.data_dir / "git" / name, ignore_errors=True)


def fetch(
    name: str,
    url: str,
    provider: Optional[str] = None,
    credential: Optional[Dict[str, Any]] = None,
    branch: Optional[str] = None,
    tag: Optional[str] = None,
    commit: Optional[str] = None,
) -> Checkout:
    """Get one branch, tag or commit. Without any of them, the main branch. Blocks on the network."""
    if commit and not _SHA.fullmatch(commit):
        raise _bad(f"'{commit}' is not a full commit ID. It has 40 characters")
    login = {}
    if credential and credential.get("personal_access_token"):
        user = credential.get("git_username") or _TOKEN_USERS.get(provider or "", "x-access-token")
        login = {"username": user, "password": credential["personal_access_token"]}
    host, _, path = url.partition("://")[2].partition("/")
    client = Urllib3HttpGitClient(f"{url.partition('://')[0]}://{host}", timeout=_TIMEOUT_SECONDS, quiet=True, **login)
    found: Dict[str, Any] = {}

    def wanted(refs: Dict[bytes, Any], depth: Optional[int] = None) -> List[bytes]:
        if commit:
            # Most servers give every commit. The others need the history of each branch.
            found["commit"] = commit.encode()
            return [] if found["commit"] in store.object_store else [found["commit"]]
        name_ = branch
        if not branch and not tag:
            head = found["head"]
            name_ = head.removeprefix(b"refs/heads/").decode() if head else None
            if name_ is None:
                raise _bad(f"The repository {url} has no main branch")
        ref = f"refs/tags/{tag}" if tag else f"refs/heads/{name_}"
        if ref.encode() not in refs:
            raise DatabricksError(
                "RESOURCE_DOES_NOT_EXIST", f"{url} has no {'tag' if tag else 'branch'} '{tag or name_}'"
            )
        found.update(commit=refs[ref.encode()], branch=None if tag else name_)
        return [] if found["commit"] in store.object_store else [found["commit"]]

    with _store(name) as store:
        try:
            remote = client.get_refs("/" + path)
            found["head"] = remote.symrefs.get(b"HEAD")
            try:
                client.fetch("/" + path, store, determine_wants=wanted, depth=1)
            except (GitProtocolError, HangupException):
                if not commit:
                    raise
                client.fetch(
                    "/" + path, store, determine_wants=lambda refs, depth=None: [v for k, v in refs.items() if v]
                )
            target = store.object_store[found["commit"]] if found["commit"] in store.object_store else None
            while isinstance(target, Tag):
                target = store.object_store[target.object[1]]
            if not isinstance(target, Commit):
                raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"{url} has no commit '{commit}'")
        except HTTPUnauthorized:
            raise DatabricksError(
                "PERMISSION_DENIED", f"{url} refused the login. Save a token for it with /api/2.0/git-credentials"
            ) from None
        except NotGitRepository:
            raise DatabricksError(
                "RESOURCE_DOES_NOT_EXIST",
                f"There is no Git repository at {url}, or it is private. "
                "For a private one, save a token with /api/2.0/git-credentials",
            ) from None
        except (GitProtocolError, HangupException, HTTPError, OSError) as e:
            raise DatabricksError("BAD_REQUEST", f"Could not read {url}: {type(e).__name__}: {e}") from None
        finally:
            client.close()
        return Checkout(target.id.decode(), found.get("branch"))


# Files


def _in_patterns(path: str, patterns: Optional[List[str]]) -> bool:
    """Sparse checkout in cone mode: the files at the top, beside, and below each folder."""
    if not patterns:
        return True
    parent = path.rpartition("/")[0]
    for pattern in patterns:
        folder = pattern.strip("/")
        if parent == "" or f"{path}/".startswith(f"{folder}/") or f"{folder}/".startswith(f"{parent}/"):
            return True
        if any(c in folder for c in "*?[") and fnmatch.fnmatch(path, f"{folder}*"):
            return True
    return False


def files_of(name: str, commit: str, patterns: Optional[List[str]] = None) -> Files:
    with _store(name) as store:
        tree = store.object_store[commit.encode()].tree
        found = {}
        for entry in iter_tree_contents(store.object_store, tree):
            path = entry.path.decode(errors="surrogateescape")
            # A submodule has no content here, and a path such as `../x` is an attack.
            if not S_ISGITLINK(entry.mode) and _in_patterns(path, patterns) and validate_path(entry.path):
                found[path] = (entry.mode, entry.sha)
        return found


def changed_files(folder: Path, files: Files) -> List[str]:
    """The files that somebody changed or deleted after the checkout."""
    return [path for path, (_, sha) in files.items() if _id_of(folder / path) != sha]


def _id_of(file: Path) -> Optional[bytes]:
    try:
        content = os.fsencode(os.readlink(file)) if file.is_symlink() else file.read_bytes()
    except OSError:
        return None
    return Blob.from_string(content).id


def write(name: str, folder: Path, before: Files, after: Files, discard: bool = False) -> List[str]:
    """Change the folder from one set of files to another. Returns the paths of the files that it wrote.

    As `git checkout` does, it keeps the changes of the user, and stops if they are in its way.
    """
    changed = {} if discard else dict.fromkeys(changed_files(folder, before))
    different = [path for path in {**before, **after} if before.get(path) != after.get(path)]
    in_the_way = [path for path in different if path in changed and path in before]
    in_the_way += [
        path
        for path in different
        if not discard
        and path not in before
        and os.path.lexists(folder / path)
        and _id_of(folder / path) != after[path][1]
    ]
    if in_the_way:
        raise DatabricksError(
            "GIT_CONFLICT",
            f"Your changes in {', '.join(sorted(in_the_way)[:5])} would be lost. Undo them first, or send "
            "dangerously_force_discard_all",
        )
    if discard:
        shutil.rmtree(folder, ignore_errors=True)
        different = list(after)
    folder.mkdir(parents=True, exist_ok=True)
    for path in set(different) - set(after):
        (folder / path).unlink(missing_ok=True)
        _remove_empty(folder, (folder / path).parent)
    written = [path for path in different if path in after]
    with _store(name) as store:
        for path in written:
            mode, sha = after[path]
            _write_file(folder, path, mode, store.object_store[sha].data)
    return written


def _remove_empty(top: Path, folder: Path) -> None:
    while folder != top and folder.is_dir() and not any(folder.iterdir()):
        folder.rmdir()
        folder = folder.parent


def _write_file(folder: Path, path: str, mode: int, content: bytes) -> None:
    file = folder / path
    for parent in reversed(file.relative_to(folder).parents[:-1]):
        # A file or a link with the name of a folder must not lead the write to another place.
        if (folder / parent).is_symlink() or (folder / parent).is_file():
            (folder / parent).unlink()
    file.parent.mkdir(parents=True, exist_ok=True)
    if file.is_symlink() or file.is_file():
        file.unlink()
    if stat.S_ISLNK(mode) and _stays_inside(folder, file, os.fsdecode(content)):
        file.symlink_to(os.fsdecode(content))
        return
    file.write_bytes(content)
    if mode & stat.S_IXUSR:
        file.chmod(file.stat().st_mode | 0o111)


def _stays_inside(folder: Path, file: Path, target: str) -> bool:
    if os.path.isabs(target):
        return False
    return Path(os.path.normpath(file.parent / target)).is_relative_to(folder)


def source_key(url: str) -> str:
    """A name for what MiniLake keeps of this repository, for jobs."""
    return hashlib.sha256(url.encode()).hexdigest()[:16]
