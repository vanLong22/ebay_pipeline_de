from pathlib import Path
import sys

import yaml


def normalize_tests(value):
    if isinstance(value, dict):
        if "tests" in value:
            if "data_tests" in value:
                raise ValueError("Both tests and data_tests are present in base metadata")
            value["data_tests"] = value.pop("tests")

        tests = value.get("data_tests")
        if isinstance(tests, list):
            for test in tests:
                if not isinstance(test, dict):
                    continue
                for definition in test.values():
                    if not isinstance(definition, dict) or "arguments" not in definition:
                        continue
                    arguments = definition.pop("arguments")
                    if not isinstance(arguments, dict):
                        raise ValueError("Generic test arguments must be a mapping")
                    collisions = definition.keys() & arguments.keys()
                    if collisions:
                        raise ValueError(f"Duplicate generic test arguments: {sorted(collisions)}")
                    definition.update(arguments)

        for child in value.values():
            normalize_tests(child)
    elif isinstance(value, list):
        for child in value:
            normalize_tests(child)


def normalize_file(path, transform):
    contents = yaml.safe_load(path.read_text(encoding="utf-8"))
    transform(contents)
    path.write_text(yaml.safe_dump(contents, sort_keys=False), encoding="utf-8")


def normalize_project(project):
    flags = project.get("flags", {})
    flags.pop("require_generic_test_arguments_property", None)
    if not flags:
        project.pop("flags", None)


def main():
    if len(sys.argv) != 2:
        raise SystemExit("Usage: normalize_dbt_base.py <dbt-project-directory>")

    project_dir = Path(sys.argv[1])
    for relative_path in (
        "models/staging/schema.yml",
        "models/marts/marts.yml",
    ):
        normalize_file(project_dir / relative_path, normalize_tests)
    normalize_file(project_dir / "dbt_project.yml", normalize_project)


if __name__ == "__main__":
    main()
