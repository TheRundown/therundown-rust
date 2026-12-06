#!/bin/sh
# Regenerates the models, parameter types, resource methods and test data from the OpenAPI file.
# Needs Python 3.9 or later with PyYAML, and rustfmt.
set -e
cd "$(dirname "$0")/.."
python3 codegen/generate.py --lang rust --out .
cargo fmt
