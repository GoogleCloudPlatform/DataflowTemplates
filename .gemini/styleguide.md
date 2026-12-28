# DataflowTemplates Code Review Style Guide

## YAML Templates (`yaml/src/main/yaml/*.yaml`)

- **`template.filesToCopy` must remain a string with Java array syntax**:
  `yaml/src/main/python/generate_yaml_java_templates.py` reads `template.filesToCopy` as a string and interpolates it directly into Java `@Template(filesToCopy = ...)` annotations (e.g., `filesToCopy: > {"main.py", "requirements.txt"}`). Do not suggest converting it to a YAML list.
- **`template.requirements` uses `{ "..." }` syntax**:
  `generate_yaml_java_templates.py` expects `{ "..." }` syntax for `template.requirements`. Do not suggest converting it to a YAML list.
- **Do not suggest manual edits to generated YAML template files**:
  `yaml/src/main/java/com/google/cloud/teleport/templates/yaml/*Yaml.java` and `yaml/README_*_Yaml.md` are auto-generated from `yaml/src/main/yaml/*.yaml` and `yaml/src/main/python/options/*.yaml`. Changes should be made in the source YAML files and regenerated.
