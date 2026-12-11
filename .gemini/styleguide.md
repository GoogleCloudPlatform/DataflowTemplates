# DataflowTemplates Code Review Style Guide

Repository-specific rules for automated code reviews in `GoogleCloudPlatform/DataflowTemplates`.

## YAML Templates (`yaml/src/main/yaml/*.yaml`)

- **`template.filesToCopy` must remain a string with Java array syntax**:
  `yaml/src/main/python/generate_yaml_java_templates.py` calls `.strip()` on `template.filesToCopy` and interpolates it directly into the Java `@Template(filesToCopy = ...)` annotation (e.g., `filesToCopy: > {"main.py", "requirements.txt"}`). Converting `filesToCopy` to a YAML sequence breaks code generation with `AttributeError: 'list' object has no attribute 'strip'`. Do not suggest converting `filesToCopy` to a YAML list.
- **`template.requirements` flow-style `{ "..." }` syntax is intentional**:
  Existing YAML templates under `yaml/src/main/yaml/` use `{ "..." }` syntax for `template.requirements`, which `generate_yaml_java_templates.py` explicitly preprocesses before YAML parsing. Do not flag `template.requirements` for using `{...}` instead of a YAML sequence.
- **Append-mode `WriteToIceberg` does not support `equality_columns` or `error_handling`**:
  In Apache Beam's `IcebergWriteSchemaTransformProvider`, both `equality_columns` and `error_handling` are restricted to `mode: merge-on-read`. Do not suggest adding `equality_columns` or `error_handling` to append-mode `WriteToIceberg` transforms.
- **Jinja conditionals with `yaml/src/main/python/main.py` `_UndefinedMarker`**:
  `main.py` renders Jinja templates with a custom `jinja2.Undefined` subclass (`_UndefinedMarker`), where an undefined variable is **not** `none` (`x is not none` evaluates to `True` when unset). When suggesting conditionals for optional boolean or numeric parameters, include `is defined` (e.g., `{% if param is defined and param is not none and param != "" %}`).
- **Keep scalar `| default(...)` literals on numeric/boolean Jinja fields**:
  Even when a parameter is marked `required: true` or has a metadata `default:` in `options/*.yaml`, keep scalar `| default(...)` literals in the YAML pipeline (such as `triggering_frequency_seconds: {{ triggeringFrequencySeconds | default(60) }}` or `batch_size: {{ batchSize | default(1000) }}`) so raw blueprint sanitizers evaluating templates with unset variables produce typed literals rather than empty strings.

## YAML Integration Tests (`yaml/src/test/java/**/*IT.java`)

- **`BigQueryResourceManager.readTable(tableName)` returns JSON at column `0`**:
  `BigQueryResourceManager.readTable()` runs `SELECT TO_JSON_STRING(t)` and returns a single JSON string column at index `0` (`row.get(0).getStringValue()`), not named columns (`row.get("col")` throws `IllegalArgumentException`). Do not flag `new JSONObject(row.get(0).getStringValue())` as a bug.
- **`BigQueryResourceManager.getTableIfExists(tableName)` throws `IllegalStateException`**:
  `getTableIfExists()` throws `IllegalStateException` when a table does not exist and never returns `null`. Catching `IllegalStateException` to verify a non-existent error table is expected.
- **BigLake Iceberg REST catalog requires bucket-root `warehouse`**:
  When configuring `https://biglake.googleapis.com/iceberg/v1/restcatalog`, `warehouse` must be `"gs://" + warehouseGcsResourceManager.getBucket()` (bucket root), not a subdirectory path. Tables are written under `<bucket>/<namespace>/` and cleaned up via `warehouseGcsResourceManager.registerTempDir(namespace)`. Do not suggest replacing the bucket root with `getGcsPath(namespace, warehouseGcsResourceManager)`.
