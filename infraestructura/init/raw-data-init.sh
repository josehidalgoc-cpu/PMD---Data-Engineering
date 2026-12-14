#!/usr/bin/env bash
set -euo pipefail
FS="${HDFS_URI:-hdfs://namenode:9000}"
hdfs dfsadmin -fs "$FS" -safemode wait
hdfs dfs -fs "$FS" -mkdir -p /raw/_metadata /raw/_legacy-official-transition
for source in cartografia chirps msp openmeteo sentinel1 poblacion; do
  [[ -d "/sources/$source" ]] || { echo "Missing official source: $source" >&2; exit 2; }
  digest=$(cd "/sources/$source" && find . -type f -print0 | sort -z | xargs -0 sha256sum | sha256sum | cut -d' ' -f1)
  marker="/raw/_metadata/official-$source-$digest.complete"
  if hdfs dfs -fs "$FS" -test -e "$marker"; then continue; fi
  # Reuse the previously verified PDF/cartography/rain blocks; their source commit is identical.
  if [[ "$source" == msp || "$source" == chirps || "$source" == cartografia ]] && hdfs dfs -fs "$FS" -test -e /raw/_metadata/upstream-a08ba63.complete && hdfs dfs -fs "$FS" -test -d "/raw/$source" && ! hdfs dfs -fs "$FS" -test -e "/raw/_metadata/official-$source.migrated"; then
    if [[ "$source" == msp ]]; then
      # Preserve the prior derived series before restoring the official original CSV.
      if hdfs dfs -fs "$FS" -test -e /raw/msp/serie_msp_provincia_semana.csv && ! hdfs dfs -fs "$FS" -test -e /raw/_legacy-official-transition/serie_msp_provincia_semana.csv; then
        hdfs dfs -fs "$FS" -cp /raw/msp/serie_msp_provincia_semana.csv /raw/_legacy-official-transition/
      fi
      if hdfs dfs -fs "$FS" -test -d /raw/msp/tablas_extraidas && ! hdfs dfs -fs "$FS" -test -d /raw/_legacy-official-transition/tablas_extraidas; then
        hdfs dfs -fs "$FS" -mv /raw/msp/tablas_extraidas /raw/_legacy-official-transition/
      fi
      hdfs dfs -fs "$FS" -put -f /sources/msp/tablas_extraidas /raw/msp/
      hdfs dfs -fs "$FS" -put -f /sources/msp/serie_msp_provincia_semana.csv /raw/msp/
    fi
  else
    hdfs dfs -fs "$FS" -mkdir -p "/raw/$source"
    for item in "/sources/$source/"*; do
      hdfs dfs -fs "$FS" -put -f "$item" "/raw/$source/"
    done
  fi
  hdfs dfs -fs "$FS" -touchz "$marker"
  hdfs dfs -fs "$FS" -touchz "/raw/_metadata/official-$source.migrated"
  echo "RAW_SOURCE_READY source=$source sha256=$digest"
done
