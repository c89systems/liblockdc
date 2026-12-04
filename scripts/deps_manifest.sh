#!/usr/bin/env bash

manifest_value() {
  local key=$1 manifest_file=$2
  sed -n "s/^${key}=//p" "$manifest_file" | head -n1
}

installed_cpktdb_manifest() {
  local manifest_file=$1 target=$2
  local version asset_name asset_hash path
  shift 2

  [ -f "$manifest_file" ] || return 1
  [ "$(manifest_value postgres "$manifest_file")" = ON ] || return 1
  for path in "$@"; do
    [ -f "$path" ] || return 1
  done

  version=$(manifest_value cpktdb_version "$manifest_file")
  asset_name=$(manifest_value cpktdb_asset_name "$manifest_file")
  asset_hash=$(manifest_value cpktdb_asset_hash "$manifest_file")
  [ -n "$version" ] && [ "$asset_name" = "cpktdb-$version-$target.tar.gz" ] &&
    [[ "$asset_hash" =~ ^[a-f0-9]{64}$ ]] || return 1

  printf 'cpktdb_version=%s\ncpktdb_asset_name=%s\ncpktdb_asset_hash=%s\n' \
    "$version" "$asset_name" "$asset_hash"
}
