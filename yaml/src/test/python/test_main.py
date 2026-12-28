import importlib
import sys
import os
import unittest
import yaml
from unittest.mock import MagicMock, call, patch, mock_open

# Mock apache_beam modules before importing main
mock_beam_yaml_main = MagicMock()


def _fake_build_pipeline_yaml_from_argv(argv):
    pipeline_yaml = ''
    remaining = []
    for arg in argv:
        if arg.startswith('--yaml_pipeline='):
            pipeline_yaml = arg.split('=', 1)[1]
        else:
            remaining.append(arg)
    return MagicMock(), remaining, pipeline_yaml, pipeline_yaml


mock_beam_yaml_main._build_pipeline_yaml_from_argv.side_effect = (
    _fake_build_pipeline_yaml_from_argv
)

sys.modules['apache_beam'] = MagicMock()
sys.modules['apache_beam.io'] = MagicMock()
sys.modules['apache_beam.io.filesystems'] = MagicMock()
sys.modules['apache_beam.yaml'] = MagicMock(main=mock_beam_yaml_main)
sys.modules['apache_beam.yaml.cache_provider_artifacts'] = MagicMock()
sys.modules['apache_beam.yaml.main'] = mock_beam_yaml_main

# Add yaml and shared yaml-template python directories to sys.path.
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../../main/python')))
sys.path.append(
    os.path.abspath(
        os.path.join(os.path.dirname(__file__), '../../../../python/src/main/python/yaml-template')
    )
)

import main

class TestMain(unittest.TestCase):

    def test_clean_undefined_recursively(self):
        # Test dictionary cleaning
        data = {
            'a': 1,
            'b': main.UNDEFINED_MARKER,
            'c': {
                'd': 2,
                'e': main.UNDEFINED_MARKER
            }
        }
        expected = {'a': 1, 'c': {'d': 2}}
        self.assertEqual(main._clean_undefined_recursively(data), expected)

        # Test list cleaning
        data = [1, main.UNDEFINED_MARKER, 2]
        expected = [1, 2]
        self.assertEqual(main._clean_undefined_recursively(data), expected)

        # Test mixed
        data = {
            'a': [1, main.UNDEFINED_MARKER],
            'b': main.UNDEFINED_MARKER
        }
        expected = {'a': [1]}
        self.assertEqual(main._clean_undefined_recursively(data), expected)

    def test_extract_jinja_variable_names(self):
        yaml_content = """
        pipeline:
            name: {{ pipeline_name }}
            transform:
                - type: {{ transform_type | default('Read') }}
        """
        expected = {'pipeline_name', 'transform_type'}
        self.assertEqual(main._extract_jinja_variable_names(yaml_content), expected)

    def test_get_cleaned_pipeline(self):
        yaml_template = """
        pipeline:
            name: {{ name }}
            optional: {{ optional_var }}
        """
        # Case 1: All variables provided
        provided = {'name': 'test_pipeline', 'optional_var': 'value'}
        result = main._get_cleaned_pipeline(yaml_template, provided)
        self.assertIn('name: test_pipeline', result)
        self.assertIn('optional: value', result)

        # Case 2: Optional variable missing (should be removed)
        provided = {'name': 'test_pipeline'}
        result = main._get_cleaned_pipeline(yaml_template, provided)
        self.assertIn('name: test_pipeline', result)
        self.assertNotIn('optional:', result)

    @patch('json.load')
    @patch('main.FileSystems')
    def test_get_pipeline_yaml(self, mock_fs, mock_load):
        mock_f = mock_open(read_data=b"pipeline: test")
        mock_fs.open.return_value = mock_f()
        argv = ['--label=goog-dataflow-provided-template-name=my-template']
        with patch("json.load") as mock_load:
            mock_load.return_value = {"my-template": "template.yaml"}
            result = main._get_pipeline_yaml(argv)
        self.assertEqual(result, "pipeline: test")
        mock_fs.open.assert_has_calls(
            [call(main.PYTHON_LAUNCHER_YAML_INDEX), call("template.yaml")])

    @patch('main.FileSystems')
    def test_get_pipeline_with_options(self, mock_fs):
        # Setup mocks
        yaml_pipeline = """
        template:
            options_file:
                - my_options
            parameters:
                - my_param
        """
        options_content = """
        options:
            - name: my_param
              parameters:
                  - expanded_param_1
                  - expanded_param_2
        """
        
        # We need to handle multiple open calls if necessary, but here only one option file
        mock_f = mock_open(read_data=options_content)
        mock_fs.open.side_effect = [mock_f()] 

        result = main._get_pipeline_with_options(yaml_pipeline)
        
        self.assertIn('expanded_param_1', result)
        self.assertIn('expanded_param_2', result)
        self.assertNotIn('options_file', result)

    @patch('main._get_pipeline_yaml')
    @patch('main._get_cleaned_pipeline')
    @patch('main._get_pipeline_with_options')
    @patch('main.cache_provider_artifacts')
    @patch('main.main') # apache_beam.yaml.main
    def test_run(self, mock_beam_main, mock_cache, mock_get_options, mock_get_cleaned, mock_get_yaml):
        # Setup
        mock_get_yaml.return_value = "pipeline: {{ var1 }}"
        mock_get_cleaned.return_value = "cleaned_pipeline"
        mock_get_options.return_value = "final_pipeline"
        
        test_args = ['--var1=value1', '--runner=DirectRunner']
        
        # Execute
        main.run(test_args)
        
        # Verify
        mock_get_cleaned.assert_called()
        # Check if provided_jinja_vars were passed correctly
        call_args = mock_get_cleaned.call_args
        self.assertEqual(call_args[0][0], "pipeline: {{ var1 }}")
        self.assertEqual(call_args[0][1], {'var1': 'value1'})
        
        mock_get_options.assert_called_with("cleaned_pipeline")
        mock_cache.cache_provider_artifacts.assert_called()
        
        # Verify final arguments passed to beam main.run
        beam_run_args = mock_beam_main.run.call_args[1]['argv']
        self.assertIn('--runner=DirectRunner', beam_run_args)
        self.assertIn('--yaml_pipeline=final_pipeline', beam_run_args)
        # Ensure jinja args are removed from pipeline args
        self.assertNotIn('--var1=value1', beam_run_args)

    @patch('main._get_pipeline_yaml')
    @patch('main.cache_provider_artifacts')
    @patch('main.main') # apache_beam.yaml.main
    def test_run_with_tuning_args(self, mock_beam_main, mock_cache, mock_get_yaml):
        # Setup
        yaml_content = """
        options:
            dataflow_service_options:
                - sdf_checkpoint_after_duration={{ sdfCheckpointAfterDuration | default('30s') }}
                - sdf_checkpoint_after_output_bytes={{ sdfCheckpointAfterOutputBytes | default('536870912') }}
        pipeline:
            type: chain
        """
        mock_get_yaml.return_value = yaml_content

        test_args = [
            '--sdfCheckpointAfterDuration=60s',
            '--sdfCheckpointAfterOutputBytes=1024'
        ]

        # Execute
        main.run(test_args)

        # Verify
        # Check that the final YAML passed to beam main has the substituted values
        beam_run_args = mock_beam_main.run.call_args[1]['argv']
        yaml_arg = next(arg for arg in beam_run_args if arg.startswith('--yaml_pipeline='))
        final_yaml = yaml_arg.split('=', 1)[1]
        
        self.assertIn('sdf_checkpoint_after_duration=60s', final_yaml)
        self.assertIn('sdf_checkpoint_after_output_bytes=1024', final_yaml)

    @patch('main._get_pipeline_yaml')
    @patch('main.cache_provider_artifacts')
    @patch('main.main')  # apache_beam.yaml.main
    def test_run_injects_ml_requirements_file(self, mock_beam_main, mock_cache, mock_get_yaml):
        yaml_content = """
        pipeline:
            type: composite
            transforms:
                - type: MLTransform
                  name: GenerateEmbeddings
                  config:
                      write_artifact_location: gs://bucket/artifacts
                      transforms:
                          - type: SentenceTransformerEmbeddings
                            config:
                                model_name: all-MiniLM-L6-v2
                                columns: ["embedding"]
        options:
            yaml_experimental_features: ['ML']
        """
        mock_get_yaml.return_value = yaml_content

        main.run(['--runner=DataflowRunner'])

        beam_run_args = mock_beam_main.run.call_args[1]['argv']
        req_args = [arg for arg in beam_run_args if arg.startswith('--requirements_file=')]
        self.assertEqual(len(req_args), 1)
        req_path = req_args[0].split('=', 1)[1]
        try:
            with open(req_path, 'r', encoding='utf-8') as f:
                self.assertEqual(f.read().splitlines(), ['sentence-transformers==5.0.0'])
        finally:
            if os.path.exists(req_path):
                os.remove(req_path)

    @patch('main._get_pipeline_yaml')
    @patch('main.cache_provider_artifacts')
    @patch('main.main')  # apache_beam.yaml.main
    def test_run_respects_existing_requirements_file(
        self, mock_beam_main, mock_cache, mock_get_yaml
    ):
        yaml_content = """
        pipeline:
            type: composite
            transforms:
                - type: MLTransform
                  config:
                      transforms:
                          - type: SentenceTransformerEmbeddings
                            config:
                                model_name: all-MiniLM-L6-v2
                                columns: ["embedding"]
        options:
            yaml_experimental_features: ['ML']
        """
        mock_get_yaml.return_value = yaml_content

        main.run(['--requirements_file=/custom/requirements.txt'])

        beam_run_args = mock_beam_main.run.call_args[1]['argv']
        req_args = [arg for arg in beam_run_args if arg.startswith('--requirements_file=')]
        self.assertEqual(req_args, ['--requirements_file=/custom/requirements.txt'])

    @patch('main.ml_dependencies', None)
    @patch('main._get_pipeline_yaml')
    @patch('main.cache_provider_artifacts')
    @patch('main.main')  # apache_beam.yaml.main
    def test_run_skips_ml_requirements_when_module_unavailable(
        self, mock_beam_main, mock_cache, mock_get_yaml
    ):
        mock_get_yaml.return_value = "pipeline:\n  type: chain\n"

        main.run(['--runner=DataflowRunner'])

        beam_run_args = mock_beam_main.run.call_args[1]['argv']
        req_args = [arg for arg in beam_run_args if arg.startswith('--requirements_file=')]
        self.assertEqual(req_args, [])

    def test_import_logs_warning_when_ml_dependencies_missing(self):
        try:
            with patch.dict(sys.modules, {'ml_dependencies': None}):
                with self.assertLogs(level='WARNING') as logs:
                    importlib.reload(main)
                self.assertIsNone(main.ml_dependencies)
                self.assertTrue(
                    any('ml_dependencies module not found' in msg for msg in logs.output)
                )
        finally:
            importlib.reload(main)

    @patch('main._get_pipeline_yaml')
    @patch('main.cache_provider_artifacts')
    @patch('main.main')  # apache_beam.yaml.main
    def test_run_redacts_inline_password_param_in_logs(
        self, mock_beam_main, mock_cache, mock_get_yaml
    ):
        yaml_content = """
        template:
            name: Test_Template
            parameters:
                - name: username
                  type: text
                - name: password
                  type: password
        pipeline:
            type: chain
            transforms:
                - type: WriteToPostgres
                  config:
                      username: "{{ username }}"
                      {% if password %}
                      password: {{ password | tojson }}
                      {% endif %}
        """
        mock_get_yaml.return_value = yaml_content
        secret = 'super-s3cr3t: "val" #1'

        with self.assertLogs(level='INFO') as logs:
            main.run([
                '--username=dbuser',
                f'--password={secret}',
                '--runner=DataflowRunner',
            ])

        combined_logs = '\n'.join(logs.output)
        self.assertNotIn('super-s3cr3t', combined_logs)
        self.assertIn(main.REDACTED_VALUE, combined_logs)
        self.assertIn('dbuser', combined_logs)

        # Actual pipeline args passed to Beam must preserve the real password.
        beam_run_args = mock_beam_main.run.call_args[1]['argv']
        yaml_arg = next(arg for arg in beam_run_args if arg.startswith('--yaml_pipeline='))
        parsed_yaml = yaml.safe_load(yaml_arg.split('=', 1)[1])
        self.assertEqual(
            parsed_yaml['pipeline']['transforms'][0]['config']['password'],
            secret,
        )

    @patch('main.FileSystems')
    @patch('main._get_pipeline_yaml')
    @patch('main.cache_provider_artifacts')
    @patch('main.main')  # apache_beam.yaml.main
    def test_run_redacts_options_file_password_param_in_logs(
        self, mock_beam_main, mock_cache, mock_get_yaml, mock_fs
    ):
        yaml_content = """
        template:
            name: Test_Template
            options_file:
                - db_options
            parameters:
                - db_common_options
        pipeline:
            type: chain
            transforms:
                - type: WriteToPostgres
                  config:
                      password: "{{ password }}"
        """
        options_content = """
        options:
            - name: db_common_options
              parameters:
                  - name: password
                    type: password
        """
        mock_get_yaml.return_value = yaml_content
        mock_fs.open.side_effect = lambda _path: mock_open(read_data=options_content)()
        secret = 'options-file-secret-999'

        with self.assertLogs(level='INFO') as logs:
            main.run([f'--password={secret}', '--runner=DataflowRunner'])

        combined_logs = '\n'.join(logs.output)
        self.assertNotIn(secret, combined_logs)
        self.assertIn(main.REDACTED_VALUE, combined_logs)

        beam_run_args = mock_beam_main.run.call_args[1]['argv']
        yaml_arg = next(arg for arg in beam_run_args if arg.startswith('--yaml_pipeline='))
        parsed_yaml = yaml.safe_load(yaml_arg.split('=', 1)[1])
        self.assertEqual(
            parsed_yaml['pipeline']['transforms'][0]['config']['password'],
            secret,
        )

    def test_redact_args_handles_equals_and_space_separated_flags(self):
        args = [
            '--password=secret1',
            '--apiKey', 'secret2',
            '--username=alice',
        ]
        self.assertEqual(
            main._redact_args(args, {'password', 'apiKey'}),
            [
                f'--password={main.REDACTED_VALUE}',
                '--apiKey', main.REDACTED_VALUE,
                '--username=alice',
            ],
        )

    def test_get_password_param_names_handles_complex_jinja_and_null_fields(self):
        yaml_with_complex_jinja = """
        template:
            name: Complex_Template
            parameters:
                - name: password
                  type: password
        pipeline:
            type: chain
            transforms:
                - type: WriteToPostgres
                  config:
                      host: {{ conn.host }}
                      password: {{ password | tojson }}
                      {% for item in items %}
                      - {{ item.name }}
                      {% endfor %}
        """
        self.assertEqual(
            main._get_password_param_names(yaml_with_complex_jinja),
            {'password'},
        )

        yaml_with_null_sections = """
        template:
            name: Null_Fields_Template
            options_file:
            parameters:
        pipeline:
            type: chain
        """
        self.assertEqual(
            main._get_password_param_names(yaml_with_null_sections),
            set(),
        )

        with self.assertLogs(level='WARNING') as logs:
            self.assertEqual(main._get_password_param_names(':\n  - [invalid'), set())
        self.assertTrue(
            any('Failed to parse template for password parameters' in m for m in logs.output)
        )

    def test_get_password_param_names_ignores_unparseable_jinja_in_pipeline(self):
        yaml_with_jinja_breaking_pipeline = """
        pipeline:
            type: chain
            transforms:
                - type: WriteToPostgres
                  config:
                      template: "nested-key-should-not-match"
                      {{ dynamic_key }}: {% if a %}foo: 1{% else %}bar: 2{% endif %}
        template:
            name: Broken_Pipeline_Jinja_Template
            parameters:
                - name: password
                  type: password
        """
        self.assertEqual(
            main._get_password_param_names(yaml_with_jinja_breaking_pipeline),
            {'password'},
        )

    @patch('main.FileSystems')
    def test_load_options_map_ignores_non_dict_options_file(self, mock_fs):
        mock_fs.open.side_effect = [
            mock_open(read_data='')(),
            mock_open(read_data='- just_a_list\n')(),
        ]
        self.assertEqual(
            main._load_options_map({'options_file': ['empty', 'list_opts']}),
            {},
        )

    @patch('main.FileSystems')
    def test_get_password_param_names_accepts_string_options_file(self, mock_fs):
        options_content = """
        options:
            - name: db_common_options
              parameters:
                  - name: password
                    type: password
        """
        mock_fs.open.side_effect = lambda _path: mock_open(read_data=options_content)()
        yaml_content = """
        template:
            options_file: db_options
            parameters:
                - db_common_options
        """
        self.assertEqual(main._get_password_param_names(yaml_content), {'password'})
        mock_fs.open.assert_called_once_with('options/db_options.yaml')

if __name__ == '__main__':
    unittest.main()
