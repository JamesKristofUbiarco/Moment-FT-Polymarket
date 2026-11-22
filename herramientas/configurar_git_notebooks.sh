#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
uv tool install 'nbstripout==0.9.2'
uv tool install 'nbdime==4.0.4'
export PATH="$(uv tool dir --bin):$PATH"

git config --local filter.nbstripout.clean 'nbstripout --keep-id --unix-newlines'
git config --local filter.nbstripout.smudge cat
git config --local filter.nbstripout.required true
git config --local diff.jupyternotebook.command 'git-nbdiffdriver diff'
git config --local merge.jupyternotebook.name 'Jupyter notebook merge driver'
git config --local merge.jupyternotebook.driver 'git-nbmergedriver merge %O %A %B %L %P'

printf '%s\n' 'Herramientas de notebooks configuradas para este repositorio.'
