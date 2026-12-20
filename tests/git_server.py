"""A small Git server on this machine, so tests of Git folders need no network."""

import base64
import os
import socket
from contextlib import contextmanager
from threading import Thread
from wsgiref.simple_server import WSGIRequestHandler, make_server

from dulwich.objects import Blob, Commit, Tree
from dulwich.repo import MemoryRepo
from dulwich.server import DictBackend
from dulwich.web import make_wsgi_chain

# MiniLake and the tests run in two containers of Docker Compose.
DOCKER_ENV = os.getenv("MINILAKE_DATA_DIR") == "/data"


class GitServer:
    def __init__(self):
        self.repo = MemoryRepo()
        self.repo.refs.set_symbolic_ref(b"HEAD", b"refs/heads/main")
        self.password = None
        self.url = ""

    def commit(self, files, ref="refs/heads/main", links=None):
        """Make a commit with exactly these files. Returns its ID."""
        store = self.repo.object_store
        ref = ref.encode()

        def tree(entries):
            node, folders = Tree(), {}
            for path, (mode, content) in entries.items():
                first, _, rest = path.partition("/")
                if rest:
                    folders.setdefault(first, {})[rest] = (mode, content)
                else:
                    blob = Blob.from_string(content)
                    store.add_object(blob)
                    node.add(first.encode(), mode, blob.id)
            for name, inner in folders.items():
                node.add(name.encode(), 0o040000, tree(inner))
            store.add_object(node)
            return node.id

        entries = {path: (0o100644, content.encode()) for path, content in files.items()}
        entries |= {path: (0o120000, target.encode()) for path, target in (links or {}).items()}
        commit = Commit()
        commit.tree = tree(entries)
        commit.parents = [self.repo.refs[ref]] if ref in self.repo.refs else []
        commit.author = commit.committer = b"A <a@example.com>"
        commit.author_time = commit.commit_time = 1
        commit.author_timezone = commit.commit_timezone = 0
        commit.message = b"change"
        store.add_object(commit)
        self.repo.refs[ref] = commit.id
        return commit.id.decode()


class _Quiet(WSGIRequestHandler):
    def log_message(self, *_):
        pass


@contextmanager
def git_server():
    """A server with one repository, at the address `url`."""
    git = GitServer()
    serve = make_wsgi_chain(DictBackend({"/team/project.git": git.repo}))

    def app(environ, start_response):
        login = environ.get("HTTP_AUTHORIZATION", "").removeprefix("Basic ")
        if git.password and not base64.b64decode(login).decode().endswith(f":{git.password}"):
            start_response("401 Unauthorized", [("WWW-Authenticate", 'Basic realm="git"')])
            return [b""]
        return serve(environ, start_response)

    # In the Compose tests, MiniLake runs in another container and must reach this one.
    host = socket.gethostbyname(socket.gethostname()) if DOCKER_ENV else "127.0.0.1"
    server = make_server("0.0.0.0" if DOCKER_ENV else host, 0, app, handler_class=_Quiet)
    Thread(target=server.serve_forever, daemon=True).start()
    git.url = f"http://{host}:{server.server_port}/team/project.git"
    try:
        yield git
    finally:
        server.shutdown()
