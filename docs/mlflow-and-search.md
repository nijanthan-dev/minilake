# MLflow and AI Search

## MLflow

The MLflow client works with MiniLake as with a workspace:

```bash
export DATABRICKS_HOST=http://localhost:8000
export DATABRICKS_TOKEN=dev
export MLFLOW_TRACKING_URI=databricks
```

```python
import mlflow

mlflow.set_experiment("/Shared/demo")
with mlflow.start_run():
    mlflow.log_param("depth", 3)
    mlflow.log_metric("loss", 0.2)
    mlflow.log_text("hello", "notes.txt")
```

- Experiments, runs, metrics, files, logged models, traces, feedback and the issues of an experiment work.
- `mlflow.set_registry_uri("databricks-uc")` keeps models in Unity Catalog, with versions and aliases. The older
  workspace registry works too, with `"databricks"`.
- The files are below the data folder of MiniLake. The client sends and gets them from MiniLake, not from a cloud.
- In a job, set `MLFLOW_TRACKING_URI=databricks`. The address and the token are there.

Limits:

- A webhook is a record. MiniLake never calls it.
- Traces belong to an experiment. They cannot go to tables of Unity Catalog.
- The lineage of a model is accepted and not kept.
- The automatic detection of issues returns `501`, because it needs a model of Databricks. Nothing serves a model.

## AI Search (Vector Search)

`databricks-ai-search`, the older `databricks-vectorsearch`, and `w.vector_search_indexes` work. This example needs a
table `demo.default.docs` with the columns `id`, `text` and `embedding`:

```python
from databricks.ai_search.client import AISearchClient

client = AISearchClient(workspace_url="http://localhost:8000", personal_access_token="dev")
client.create_endpoint_and_wait(name="local", endpoint_type="STANDARD")
index = client.create_delta_sync_index_and_wait(
    endpoint_name="local", index_name="demo.default.docs_index", source_table_name="demo.default.docs",
    pipeline_type="TRIGGERED", primary_key="id", embedding_dimension=2, embedding_vector_column="embedding",
)
print(index.similarity_search(query_vector=[1.0, 0.0], columns=["id", "text"], num_results=3))
```

- Delta Sync and Direct Access indexes work, and so do vector, keyword (`FULL_TEXT`) and `HYBRID` search, filters,
  facets and scans.
- An index can make its own embeddings with a model server that you run:

  ```bash
  docker run ... -e MINILAKE_AI_URL=http://host.docker.internal:11434/v1 -e MINILAKE_AI_EMBEDDING_MODEL=<model> ...
  ```

  Without `MINILAKE_AI_EMBEDDING_MODEL`, the name of the embedding endpoint is the name of the model. The server must
  be on this machine or in a private network.

Differences from Databricks:

- MiniLake compares the query with every row. The result is exact, but a very large index is slow.
- A filter always runs before the search. A source table needs no Change Data Feed.
- A reranker is accepted and does not change the order.
- There is no SQL function `vector_search()`, and there are no metrics of an endpoint.
