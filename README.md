# Splink on Snowflake via Snowpark Connect for Spark

Run [Splink v4](https://github.com/moj-analytical-services/splink) probabilistic record linkage on Snowflake using Snowpark Connect for Spark (SCOS). Three approaches are demonstrated:

> **Read the article:** [Splink on Snowflake](https://medium.com/@shreshta.balachandar/identity-resolution-with-splink-on-snowflake-5a99937026d8)

1. **Lift-and-shift with Java UDF JARs** — zero Splink code changes; upload the bundled similarity JARs
2. **Zero-JAR with RapidFuzz** — replace JARs with Python scalar UDFs backed by RapidFuzz (C++ engine, Anaconda channel)
3. **Native Snowflake Function Optimization** — register Snowflake's native `JAROWINKLER_SIMILARITY` directly via Snowpark Connect (about **2.2X faster end-to-end** in our benchmark)

## Prerequisites

- A Snowflake account with permissions to create the Setup Resources

## Setup

### 1. Run the setup script

Execute [`00_setup.sql`](00_setup.sql) in Snowsight or SnowSQL. This creates:

- `SPLINK_ROLE` with appropriate grants
- `SPLINK_WH` (MEDIUM warehouse)
- `SPLINK_DEMO.PUBLIC` schema
- `SPLINK_COMPUTE_POOL` (CPU_X64_S, 1 node)
- `SPLINK_GITHUB_EAI` (External Access Integration for GitHub — Splink downloads sample data from `raw.githubusercontent.com`)

### 2. Configure the Compute Pool

After the compute pool is created, you must add the **PyPi artifact repository** to it so that Python packages (splink, rapidfuzz, etc.) can be installed at runtime.

In Snowsight, navigate to the compute pool settings and add the PyPi repository.

### 3. Create a Notebook Service

Create a new Notebook (or SCOS service) using the compute pool, EAI, and Python version shown below:

![Service Configuration](assets/service_config_screenshot.png)

**Key settings:**
- **Compute Pool:** `SPLINK_COMPUTE_POOL`
- **External Access Integration:** `SPLINK_GITHUB_EAI`
- **Python Version:** `3.12`
- **Role:** `SPLINK_ROLE`
- **Runtime version:** `v2.6` or higher

### 4. Install dependencies

Each notebook installs its own dependencies from `pyproject.toml` using `uv`. Ensure `pyproject.toml` is in the same directory as the notebooks (or adjust the path in the install cell).

**Note on RapidFuzz:** Notebook 02 uses RapidFuzz for string similarity UDFs. This package is *not* installed locally — it's resolved server-side from Snowflake's Anaconda channel via the `snowpark.connect.udf.packages` configuration. No local install is needed.

## Notebooks

| Notebook | Approach | JARs Required |
|----------|----------|---------------|
| [`01_splink_with_jars.ipynb`](01_splink_with_jars.ipynb) | Native Splink with Java UDF JARs | Yes (2 JARs uploaded via `addArtifact`) |
| [`02_splink_rapidfuzz.ipynb`](02_splink_rapidfuzz.ipynb) | Python UDFs with RapidFuzz | No |
| [`native-functions-benchmark/01_scos_jars_baseline.ipynb`](native-functions-benchmark/01_scos_jars_baseline.ipynb) | Benchmark baseline with Java UDF JARs | Yes |
| [`native-functions-benchmark/02_scos_native_jaro_winkler.ipynb`](native-functions-benchmark/02_scos_native_jaro_winkler.ipynb) | Benchmark with native `JAROWINKLER_SIMILARITY` | Damerau-Levenshtein JAR only |

All notebooks run the full Splink pipeline on the `historical_50k` synthetic dataset (50,000 rows):
1. Load data into a Snowflake-backed Spark DataFrame
2. Configure comparisons and blocking rules
3. Train the model (probability estimation, u-estimation, EM)
4. Predict matches (threshold >= 0.85) and cluster entities (threshold >= 0.95)

## Jaro-Winkler Acceleration with Native Functions

With the newer Snowpark Connect versions, you can expose Snowflake's native functions (and custom UDFs) directly into Spark SQL or with Spark Dataframes using the `register_native_snowflake_function` method.

Because Jaro-Winkler is used quite often in Splink linkage models, routing it to Snowflake's native `JAROWINKLER_SIMILARITY` eliminates UDF execution boundaries, avoids the JVM and serialization/deserialization overhead with using a Java UDF, and can deliver a meaningful speedup. In the benchmark in this repo (`historical_50k`, MEDIUM warehouse, `snowpark-connect==1.41.0`, `splink==4.0.16`, single run), the end-to-end runtime dropped from 502.6s to 226.0s (**2.22X faster**), and the `predict` phase was **4.87X faster** than the bundled Java UDF. Results will vary with data, warehouse size and workload.

Here's how you can use a native Snowflake function with Splink. Remember that Snowflake's native `JAROWINKLER_SIMILARITY` uses a 0-100 scale rather than 0-1, so you will need to adjust your thresholds.

```python
from pyspark.sql.types import DoubleType
from snowflake.snowpark_connect import (
    init_spark_session,
    register_native_snowflake_function,
)

# 1. Initialize Spark session with Snowpark Connect
spark = init_spark_session(app_name="splink-native-jw-example")

# 2. Register Snowflake's native JAROWINKLER_SIMILARITY under a Spark SQL name
# First argument: Spark session object created above
# Second argument: Spark function name desired for the Snowflake native function
# Third arg: Snowflake native function or Snowflake UDF name
# Fourth arg: Snowflake native function return type
jw_native = register_native_snowflake_function(
    spark, "jw_native", "JAROWINKLER_SIMILARITY", DoubleType()
)

# 3. Use in Splink custom comparison dicts
# NOTE: Snowflake's native function returns an INTEGER 0-100 (unlike the JAR's 0-1 scale),
# so cut-off thresholds are expressed on the 0-100 scale (e.g., 92, 88, 70).
name_comparison = {
    "output_column_name": "full_name",
    "comparison_description": "Name JW (native JAROWINKLER_SIMILARITY)",
    "comparison_levels": [
        {
            "sql_condition": "`full_name_l` IS NULL OR `full_name_r` IS NULL",
            "label_for_charts": "Null",
            "is_null_level": True,
        },
        {"sql_condition": "`full_name_l` = `full_name_r`", "label_for_charts": "Exact"},
        {
            "sql_condition": "jw_native(`full_name_l`, `full_name_r`) >= 92",
            "label_for_charts": "JW >= 0.92",
        },
        {
            "sql_condition": "jw_native(`full_name_l`, `full_name_r`) >= 88",
            "label_for_charts": "JW >= 0.88",
        },
        {"sql_condition": "ELSE", "label_for_charts": "All other"},
    ],
}
```

See [`native-functions-benchmark/`](native-functions-benchmark/) for full benchmark scripts and step-by-step timings.

## Troubleshooting

### Missing Scala Runtime for Splink JARs (`ClassNotFoundException`)
When running with Splink's Java/Scala similarity JARs, uploading only `similarity_jar_location()` will fail with `ClassNotFoundException: scala.Serializable` because the remote SCOS execution sandbox does not bundle the Scala 2.12 runtime.

**Fix:** Locate and upload the `scala-library-2.12*.jar` packaged with PySpark alongside Splink's similarity JAR:

```python
import glob
import os
import pyspark
from splink.backends.spark import similarity_jar_location

similarity_jar = similarity_jar_location()
scala_candidates = glob.glob(
    os.path.join(os.path.dirname(pyspark.__file__), "jars", "scala-library-2.12*.jar")
)
assert scala_candidates, "scala-library-2.12*.jar not found under pyspark/jars"
scala_jar = scala_candidates[0]

spark.addArtifact(similarity_jar)
spark.addArtifact(scala_jar)
```

### Splink Version Pinning (`splink==4.0.16`)
Ensure you pin `splink==4.0.16` in `pyproject.toml`. The Similarity JAR in Splink v4.0.17 does not bundle all the transitive dependencies, and you may see the following error:

```
java.lang.NoClassDefFoundError: org/apache/commons/text/similarity/JaroWinklerSimilarity
at function_handler_0//uk.gov.moj.dash.linkage.JaroWinklerSimilarity.call(Similarity.scala:60)
at function_handler_0//SASCustomerUDF.evaluate(InlineCode.java:10)
Caused by: java.lang.ClassNotFoundException: org.apache.commons.text.similarity.JaroWinklerSimilarity
```

## Teardown

When you're done, run [`99_teardown.sql`](99_teardown.sql) to drop all resources created by this project.

## References

- [Splink Documentation](https://moj-analytical-services.github.io/splink/)
- [Snowpark Connect for Spark](https://docs.snowflake.com/en/developer-guide/snowpark-connect/overview)
- [RapidFuzz](https://github.com/maxbachmann/RapidFuzz)
