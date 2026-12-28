#
# Copyright (C) 2024 Google Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not
# use this file except in compliance with the License. You may obtain a copy of
# the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations under
# the License.
#

import argparse
import datetime
import jinja2
import json
import logging
import pprint
import re
import tempfile
import yaml

from apache_beam.io.filesystems import FileSystems
from apache_beam.yaml import cache_provider_artifacts
from apache_beam.yaml import main
from jinja2 import Environment, meta

try:
    import ml_dependencies
except ImportError:
    logging.warning(
        "ml_dependencies module not found; automatic ML runtime dependency "
        "injection is disabled. Ensure ml_dependencies.py is included in "
        "filesToCopy for ML templates."
    )
    ml_dependencies = None

UNDEFINED_MARKER = "__UNDEFINED_JINJA_VARIABLE__"
REDACTED_VALUE = "<REDACTED>"
PYTHON_LAUNCHER_YAML_INDEX = "yaml-templates-index"
GOOG_DATAFLOW_PROVIDED_TEMPLATE_NAME = 'goog-dataflow-provided-template-name'

class _UndefinedMarker(jinja2.Undefined):
    """A Jinja Undefined class that renders to special marker string."""
    def __str__(self):
        return UNDEFINED_MARKER

def _clean_undefined_recursively(d):
    """
    Recursively traverses the template and remove all keys or items
    that have the value of the UNDEFINED_MARKER.
    """
    if isinstance(d, dict):
        return {
            k: _clean_undefined_recursively(v)
            for k, v in d.items() if v != UNDEFINED_MARKER
        }
    elif isinstance(d, list):
        return [_clean_undefined_recursively(i) for i in d if i != UNDEFINED_MARKER]
    return d


def _get_template_name(argv):
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument('--label', '--labels', dest='labels', action='append', default=None)
    arg_label, _ = parser.parse_known_args(argv)
    template_name = None
    pattern = re.compile(GOOG_DATAFLOW_PROVIDED_TEMPLATE_NAME + r'=([\w-]+)')
    for label in arg_label.labels:
        matched = pattern.search(label)
        if matched:
            return matched.group(1)


def _get_yaml_file_name(template_name):
    with FileSystems.open(PYTHON_LAUNCHER_YAML_INDEX) as fin:
        yaml_index = json.load(fin)
    return yaml_index[template_name]


def _get_pipeline_yaml(argv):
    """Reads the pipeline definition from the yaml file set by options.

    This function uses the 'goog-dataflow-provided-template-name' label
    passed in and a "yaml-templates-index" file to find the yaml file in
    current working directory of the execution environment. It opens the file,
    reads its content, decodes it as a string, and returns it. 

    Reminder - The 'template.yaml' file is just the renamed yaml 

    Returns:
        str: The content of the 'template.yaml' file as a string.
    """
    template_name = _get_template_name(argv)
    template_file_name = _get_yaml_file_name(template_name)
    with FileSystems.open(template_file_name) as fin:
        pipeline_yaml = fin.read().decode()
    return pipeline_yaml


def _load_options_map(template_section):
    """Loads parameter group definitions referenced by `options_file`."""
    options_map = {}
    options_files = template_section.get('options_file') or []
    if isinstance(options_files, str):
        options_files = [options_files]
    for name in options_files:
        try:
            with FileSystems.open(f"options/{name}.yaml") as f:
                options_data = yaml.safe_load(f)
                if isinstance(options_data, dict):
                    for opt in (options_data.get('options') or []):
                        if isinstance(opt, dict) and 'name' in opt:
                            options_map[opt['name']] = opt.get('parameters') or []
        except Exception as e:
            logging.warning(f"Could not read options file: options/{name}.yaml. Error: {e}")
    return options_map


def _get_pipeline_with_options(yaml_pipeline):
    """Expands the YAML template by merging options from `options_file` directives.

    Args:
        yaml_pipeline (str): The YAML pipeline content as a string.

    Returns:
        str:  The content of the 'template.yaml' file with options as a string.
    """
    data = yaml.safe_load(yaml_pipeline)
    template_section = data.get('template', {})

    if 'options_file' in template_section:
        options_map = _load_options_map(template_section)

        expanded_params = []
        for param in (template_section.get('parameters') or []):
            if isinstance(param, str) and param in options_map:
                expanded_params.extend(options_map[param])
            else:
                expanded_params.append(param)

        data['template']['parameters'] = expanded_params
        del data['template']['options_file']
        return yaml.dump(data)
    else:
        return yaml_pipeline


def _extract_template_section_yaml(yaml_template):
    """Extracts the top-level `template:` YAML block to avoid Jinja in `pipeline:`."""
    lines = yaml_template.splitlines()
    top_indent = None
    for line in lines:
        stripped = line.lstrip()
        if not stripped or stripped.startswith('#') or stripped in ('---', '...'):
            continue
        indent = len(line) - len(stripped)
        if top_indent is None or indent < top_indent:
            top_indent = indent
    if top_indent is None:
        return None

    template_lines = []
    in_template = False
    for line in lines:
        stripped = line.lstrip()
        indent = len(line) - len(stripped)
        if not in_template:
            if indent == top_indent and re.match(r'template\s*:(?:\s|$)', stripped):
                in_template = True
                template_lines.append(line)
        else:
            if not stripped or stripped.startswith('#') or indent > top_indent:
                template_lines.append(line)
            else:
                break
    return '\n'.join(template_lines) if template_lines else None


def _get_password_param_names(yaml_template):
    """Returns parameter names marked `type: password` in template metadata."""
    data = None
    template_block = _extract_template_section_yaml(yaml_template)
    if template_block is not None:
        try:
            data = yaml.safe_load(template_block)
        except Exception as e:
            logging.warning("Failed to parse template section for password parameters: %s", e)
            return set()
    else:
        try:
            stripped = re.sub(r'\{\{.*?\}\}', '', yaml_template, flags=re.DOTALL)
            stripped = re.sub(r'\{%.*?%\}', '', stripped, flags=re.DOTALL)
            stripped = re.sub(r'\{#.*?#\}', '', stripped, flags=re.DOTALL)
            data = yaml.safe_load(stripped)
        except Exception as e:
            logging.warning("Failed to parse template for password parameters: %s", e)
            return set()
    if not isinstance(data, dict):
        return set()
    template_section = data.get('template')
    if not isinstance(template_section, dict):
        return set()

    options_map = (
        _load_options_map(template_section)
        if 'options_file' in template_section
        else {}
    )
    password_params = set()
    for param in (template_section.get('parameters') or []):
        if isinstance(param, str) and param in options_map:
            entries = options_map[param]
        else:
            entries = [param]
        for entry in entries:
            if (
                isinstance(entry, dict)
                and entry.get('type') == 'password'
                and entry.get('name')
            ):
                password_params.add(entry['name'])
    return password_params


def _redact_args(args, password_param_names, yaml_pipeline_override=None):
    """Returns a copy of CLI args with password values and rendered YAML redacted."""
    redacted = []
    redact_next = False
    for arg in args:
        if redact_next:
            redacted.append(REDACTED_VALUE)
            redact_next = False
            continue
        if yaml_pipeline_override is not None and arg.startswith('--yaml_pipeline='):
            redacted.append(f'--yaml_pipeline={yaml_pipeline_override}')
            continue
        if arg.startswith('--'):
            flag_body = arg[2:]
            if '=' in flag_body:
                key, _ = flag_body.split('=', 1)
                if key in password_param_names:
                    redacted.append(f'--{key}={REDACTED_VALUE}')
                    continue
            elif flag_body in password_param_names:
                redacted.append(arg)
                redact_next = True
                continue
        redacted.append(arg)
    return redacted


def _redact_jinja_vars(provided_jinja_vars, password_param_names):
    """Returns a copy of Jinja variables with password values redacted."""
    return {
        k: (REDACTED_VALUE if k in password_param_names else v)
        for k, v in provided_jinja_vars.items()
    }


def _get_cleaned_pipeline(yaml_template, provided_jinja_vars):
    """Renders the Jinja template and removes unused optional fields."""
    env = Environment(undefined=_UndefinedMarker)
    template = env.from_string(yaml_template)
    rendered_yaml = template.render(datetime=datetime, **provided_jinja_vars)

    data = yaml.safe_load(rendered_yaml)
    cleaned_data = _clean_undefined_recursively(data)
    return yaml.dump(cleaned_data)


def _extract_jinja_variable_names(yaml_pipeline):
    """Parses a YAML pipeline string to extract Jinja variable names.

    This function uses a regular expression to find all occurrences of Jinja-style
    placeholders (e.g., `{{ my_var | default('foo') }}`) and extracts the
    variable names.

    Args:
        yaml_pipeline (str): The YAML pipeline content as a string.

    Returns:
        set: A set of unique Jinja variable names found in the pipeline.
    """
    env = Environment()
    template = env.parse(yaml_pipeline)
    return meta.find_undeclared_variables(template)


def run(argv=None):
    """Runs a Beam YAML pipeline, processing command-line arguments for Jinja
    templating.

    This method orchestrates the execution of a Beam pipeline defined in
    'template.yaml'. It parses command-line arguments, distinguishing between
    standard pipeline options and those intended as Jinja templating variables.
    It then prepares these variables and the YAML pipeline definition for
    processing by `apache_beam.yaml.main.run`.

    Args:
        argv (list, optional): A list of command-line arguments. If None,
            `sys.argv` is used. Defaults to None.

    The method performs the following steps:
    1. Retrieves the YAML pipeline definition from 'template.yaml'.
    2. Extracts Jinja variable names from the YAML pipeline.
    3. Parses command-line arguments.
    4. Filters out standard pipeline arguments, treating the rest as Jinja
    variables.
    5. Reads the YAML pipeline definition from 'template.yaml'.
    6. Constructs the final argument list for `apache_beam.yaml.main.run`.
    7. Caches Beam YAML provider artifacts.
    8. Executes the Beam pipeline.
    """

    raw_yaml_pipeline = _get_pipeline_yaml(argv)
    logging.info("Yaml pipeline: \n%s\n", pprint.pformat(raw_yaml_pipeline, indent=2))

    password_param_names = _get_password_param_names(raw_yaml_pipeline)

    yaml_pipeline_jinja_variables = _extract_jinja_variable_names(raw_yaml_pipeline)
    logging.info("Jinja variables: \n%s\n", pprint.pformat(yaml_pipeline_jinja_variables,indent=2))

    parser = argparse.ArgumentParser(allow_abbrev=False)
    # TODO(https://github.com/apache/beam/issues/37475): re-enable passing jinja_variable_flags when conflict resolved
    parser.add_argument(
      '--jinja_variable_flags',
      default=[],
      type=lambda s: s.split(','),
      help='A list of flag names that should be used as jinja variables.')

    _, pipeline_args = parser.parse_known_args(argv)
    logging.info("Original pipeline args: \n%s\n", \
                 pprint.pformat(_redact_args(pipeline_args, password_param_names),indent=2))

    # Filter out for only jinja args
    jinja_pipeline_args = \
        [arg for arg in pipeline_args \
            if arg.split('=',1)[0].strip('--') in yaml_pipeline_jinja_variables]
    logging.info("Jinja pipeline args found: \n%s\n", \
                    pprint.pformat(_redact_args(jinja_pipeline_args, password_param_names), indent=2))

    # Remove jinja pipeline args from pipeline args
    pipeline_args = \
        [arg for arg in pipeline_args \
            if arg.split('=',1)[0].strip('--') not in yaml_pipeline_jinja_variables]
    logging.info("Pipeline args without jinja args: \n%s\n", \
                    pprint.pformat(_redact_args(pipeline_args, password_param_names),indent=2))

    # Process args as key value pairs for later jinja processing.
    provided_jinja_vars = {}    
    for arg in jinja_pipeline_args:
        arg_key_value = arg.strip('--').split('=', 1)
        provided_jinja_vars[arg_key_value[0]] = arg_key_value[1]
    redacted_jinja_vars = _redact_jinja_vars(provided_jinja_vars, password_param_names)
    logging.info("Jinja variables provided: \n%s\n", \
                    pprint.pformat(redacted_jinja_vars,indent=2))

    # Get the cleaned YAML removing unused optional fields.
    cleaned_yaml = _get_cleaned_pipeline(raw_yaml_pipeline, provided_jinja_vars)
    # Get final YAML pipeline with options merged.
    yaml_pipeline = _get_pipeline_with_options(cleaned_yaml)
    if any(k in provided_jinja_vars for k in password_param_names):
        logged_yaml_pipeline = _get_pipeline_with_options(
            _get_cleaned_pipeline(raw_yaml_pipeline, redacted_jinja_vars)
        )
    else:
        logged_yaml_pipeline = yaml_pipeline
    logging.info("Final YAML to be executed:\n%s", logged_yaml_pipeline)

    # Save the pipeline yaml template to the appropriate pipeline option
    pipeline_args.append(f'--yaml_pipeline={yaml_pipeline}')

    # Inject worker runtime ML dependencies when not explicitly overridden
    has_req_file = any(
        arg == '--requirements_file' or arg.startswith('--requirements_file=')
        for arg in pipeline_args)
    if not has_req_file and ml_dependencies is not None:
        runtime_deps = ml_dependencies.get_runtime_dependencies(pipeline_args)
        if runtime_deps:
            with tempfile.NamedTemporaryFile(
                mode='w', suffix='.txt', prefix='requirements_', delete=False
            ) as f:
                for dep in runtime_deps:
                    f.write(f'{dep}\n')
                temp_requirements_path = f.name
            pipeline_args.append(f'--requirements_file={temp_requirements_path}')

    logging.info("Final pipeline args: \n%s\n", \
                 pprint.pformat(
                     _redact_args(
                         pipeline_args,
                         password_param_names,
                         yaml_pipeline_override=logged_yaml_pipeline,
                     ),
                     indent=2,
                 ))

    # Cache provider artifacts
    cache_provider_artifacts.cache_provider_artifacts()

    # Run with updated pipeline args
    main.run(argv=pipeline_args)

if __name__ == '__main__':
    logging.getLogger().setLevel(logging.INFO)
    run()
