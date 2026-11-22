#!/bin/sh
set -eu
out=${1:?Pass the output directory}
mkdir -p "$out"
cp LICENSE "$out/Orunara-Apache-2.0"
go list -m -f '{{if .Dir}}{{.Path}} {{.Dir}}{{end}}' all | while read -r module dir; do
  test -n "$dir" || continue
  for file in "$dir"/LICENSE* "$dir"/NOTICE* "$dir"/COPYING*; do
    test -f "$file" || continue
    mkdir -p "$out/$module"
    cp "$file" "$out/$module/"
  done
done
