#!/bin/sh
set -eu
python -m pip install --disable-pip-version-check --no-input 'huggingface_hub==1.33.0'
exec python "$@"
