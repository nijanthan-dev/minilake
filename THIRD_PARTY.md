# Software of other projects

MiniLake itself has the MIT license, see [LICENSE](LICENSE). The container images also contain software
of other projects. All of it is open source. No image contains software of Databricks that is not open
source. "Databricks" is a trademark of Databricks, Inc. MiniLake is not a product of that company.

## Main image

| Software | License | License text in the image |
| --- | --- | --- |
| Debian packages and Python | Their own, mostly GPL, MIT, BSD, and PSF-2.0 | `/usr/share/doc/*/copyright`, `/usr/share/common-licenses` |
| Python packages | Their own, mostly MIT, BSD, and Apache-2.0 | `/usr/local/lib/python3.14/site-packages/*.dist-info` |
| dulwich, for Git folders | Apache-2.0, at your choice GPL-2.0 or later | `/usr/local/lib/python3.14/site-packages/dulwich-*.dist-info` |
| DuckDB extension `delta` | MIT | [duckdb/duckdb-delta](https://github.com/duckdb/duckdb-delta) |
| JavaScript packages of the web UI | Their own, mostly MIT | `/ui/licenses.txt` on the MiniLake server |
| Delta Lake 3.2.1, Unity Catalog 0.2.1, and the jars they need | Apache-2.0, and others that are in the jars | `/usr/share/common-licenses/Apache-2.0` |

Databricks started Delta Lake, Unity Catalog, and databricks-sdk, and publishes them with the license Apache-2.0.
`src/minilake/mcp/api_index.json` has the names and types of the calls in databricks-sdk, and no text from it.
The module `databricks.connect` in the serverless images is from MiniLake, not from Databricks.

## Serverless images

| Software | License | License text in the image |
| --- | --- | --- |
| Ubuntu packages | Their own | `/usr/share/doc/*/copyright`, `/usr/share/common-licenses` |
| OpenJDK 17 | GPL-2.0 with the Classpath Exception | `/usr/share/doc/openjdk-17-jre-headless/copyright` |
| Apache Spark 4.3.0 and the jars it needs | Apache-2.0, and others that the file names | `/licenses/spark` |
| Delta Lake 4.5.0 and Unity Catalog 0.8.0 | Apache-2.0 | `/usr/share/common-licenses/Apache-2.0` |
| Protocol Buffers 4.37.1 | BSD-3-Clause | [protocolbuffers/protobuf](https://github.com/protocolbuffers/protobuf/blob/main/LICENSE) |
| Python packages | Their own, mostly MIT, BSD, and Apache-2.0 | `/usr/local/lib/python3.12/dist-packages/*.dist-info` |

The source code of the Ubuntu and Debian packages is on <https://archive.ubuntu.com/ubuntu> and
<https://deb.debian.org/debian>.

## Not in an image

MiniLake works with the Databricks CLI, the Databricks extension for VS Code, and the Databricks Terraform
provider, but contains none of them. You install them yourself, under their own licenses.
