# Podman

MiniLake works with Podman instead of Docker. Podman serves the API of Docker on its own socket, and MiniLake uses
that socket to start the containers for Spark jobs and serverless compute.

## Start MiniLake

1. Turn on the socket.

   On Linux:

   ```bash
   systemctl --user enable --now podman.socket
   ```

   On macOS and Windows, the Podman machine does this: `podman machine init`, then `podman machine start`.

2. Make a network. Containers reach each other on it:

   ```bash
   podman network create minilake
   ```

3. Start MiniLake:

   ```bash
   SOCKET=$(podman info --format '{{.Host.RemoteSocket.Path}}')
   podman run -d --name minilake --network minilake -p 127.0.0.1:8000:8000 \
     --security-opt label=disable \
     -v ${SOCKET#unix://}:/var/run/docker.sock -v minilake_data:/data \
     ghcr.io/nijanthan-dev/minilake:1.17.0
   ```

`--security-opt label=disable` lets the container use the socket on a system with SELinux, such as Fedora and the
Podman machine. MiniLake gives the same option to the containers it starts. Whoever can use the socket can start any container as your user, as with Docker.

Use `podman` in place of `docker` in every other command of these guides, for example
`podman exec minilake minilake serverless create --version 6`.

## Without the network

Without `--network minilake`, rootless Podman gives a container no address. Then MiniLake puts a job into its own
network. Jobs work, but `minilake serverless create` does not, and MiniLake tells you so.

[Kafka](kafka.md) works there too, and jobs find it at `127.0.0.1:9092`. For programs on your computer, start MiniLake
with one more option: `-p 127.0.0.1:9092:19092`.

## Podman Compose

`docker-compose.yml` takes the path of the socket from `DOCKER_SOCK`:

```bash
export DOCKER_SOCK=$(podman info --format '{{.Host.RemoteSocket.Path}}' | sed 's|^unix://||')
podman compose up -d
```

## VS Code

### The Databricks extension

The extension needs port 443 (see [VS Code](vscode.md)). Rootless Podman cannot open a port below 1024 until you allow
it. This command asks for your password on Linux, and the setting ends with a restart of the machine:

```bash
sudo sysctl net.ipv4.ip_unprivileged_port_start=443
```

With a Podman machine, run it there:

```bash
podman machine ssh sudo sysctl net.ipv4.ip_unprivileged_port_start=443
```

Then start MiniLake as above, with two more options: `-p 127.0.0.1:443:8443` and `-e MINILAKE_TLS=1`. Continue with
step 1 of [the VS Code guide](vscode.md#connect), and use `podman cp` there.

### Dev Containers

1. Set `"dev.containers.dockerPath": "podman"` in the settings of VS Code. With the Container Tools extension, also set
   `"containers.containerClient": "com.microsoft.visualstudio.containers.podman"`.
2. Put your dev container on the network of MiniLake, in `devcontainer.json`:

   ```json
   {
     "image": "mcr.microsoft.com/devcontainers/python:3.12",
     "runArgs": ["--network=minilake", "--userns=keep-id"],
     "containerEnv": {"DATABRICKS_HOST": "http://minilake:8000", "DATABRICKS_TOKEN": "dev"}
   }
   ```

`WorkspaceClient()` then needs no arguments. To run Spark code from the dev container, see
[serverless instances](serverless.md).

## MiniLake without a container

`pip` and `uv` installs find Podman through `DOCKER_HOST`:

```bash
export DOCKER_HOST=unix://$(podman info --format '{{.Host.RemoteSocket.Path}}' | sed 's|^unix://||')
minilake --port 8000
```

## What was tested

Rootless Podman 6.2 on Fedora 45 with SELinux, and the Podman of the Ubuntu machines of GitHub: Spark jobs, notebooks,
serverless tasks, an instance, HTTPS on port 443, and Compose. `./scripts/verify-podman.sh <image>` repeats most of it
on your machine. Podman Desktop and VS Code itself were not part of the tests.

## If it does not work

| What you see | What to do |
|---|---|
| `Docker is not reachable`, with `Permission denied` | Add `--security-opt label=disable` |
| `Docker is not reachable`, with `No such file or directory` | Turn on the socket (step 1). Check its path with `podman info` |
| `An instance needs its own port` | Start MiniLake with `--network minilake` |
| `rootlessport cannot expose privileged port 443` | Run the `sysctl` command above |
