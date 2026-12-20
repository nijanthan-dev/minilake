# Databricks extension for VS Code

The official extension works with MiniLake. The tests used version 3.2.0 on macOS. Databricks publishes it under
its own license, and it is not a part of MiniLake.

With Podman, read [this part](podman.md#vs-code) first.

## Connect

The extension accepts only `https://` and only the standard port 443. So start MiniLake like this:

```bash
docker run -d --name minilake -p 127.0.0.1:8000:8000 -p 127.0.0.1:443:8443 \
  -e MINILAKE_TLS=1 \
  -v /var/run/docker.sock:/var/run/docker.sock -v minilake_data:/data \
  ghcr.io/nijanthan-dev/minilake:1.17.0
```

1. Copy the certificate of MiniLake: `docker cp minilake:/data/certs/minilake.crt ~/.minilake.crt`
2. Add a profile to `~/.databrickscfg`. `skip_verify` is for the CLI inside the extension, and only for this profile:

   ```ini
   [minilake]
   host        = https://localhost
   token       = dev
   skip_verify = true
   ```

3. Put the same address in a target of your `databricks.yml`: `workspace: {host: "https://localhost"}`.
4. Quit VS Code. Then start it from a terminal, so that it trusts the certificate:
   `NODE_EXTRA_CA_CERTS=~/.minilake.crt code .`
5. In the Databricks view, choose the target and the profile `minilake`, then choose serverless.

You can also trust the certificate on the whole computer: see [Native HTTPS](configuration.md#native-https).

## What works

| Action | Notes |
|---|---|
| Sign in with a profile | Any token is accepted |
| Browse Unity Catalog, the workspace and clusters | |
| Deploy a bundle, and see its resources | Same limits as [the CLI](databricks-cli.md#bundles) |
| Run File as Workflow, for a Python file and a notebook | With the output, or the notebook, in a tab |
| Synchronize | |

- The extension asks for serverless version 1, which has no image here. So **Run File as Workflow** uses Spark 3.5.
  A job in your bundle uses the version that you write in it.
- **Upload and Run File** and **Databricks Connect** need Spark on a cluster. Clusters in MiniLake have no Spark.
  Connect your code to a [serverless instance](serverless.md) instead.
- The extension logs a warning about model limits of Unity Gateway, which MiniLake does not have.
