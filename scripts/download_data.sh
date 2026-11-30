#!/usr/bin/env bash
# Downloads the three source datasets into data/ using the filenames dbt expects.
# Safe to re-run: existing files are skipped (delete a file to refresh it).
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data/cscl

fetch() {  # fetch <url> <dest>
  [ -s "$2" ] && { echo "skip  $2 (exists)"; return; }
  echo "fetch $2"
  curl -fsSL --compressed --retry 3 -o "$2.tmp" "$1" && mv "$2.tmp" "$2"
}

# NYC Motor Vehicle Collisions - Crashes (NYC Open Data h9gi-nx95).
# Pulled page-by-page from the SODA API (the one-shot CSV export is slow and drops connections),
# keeping only the columns the staging model uses.
if [ ! -s data/collisions.csv ]; then
  echo "fetch data/collisions.csv"
  cols="collision_id,crash_date,crash_time,latitude,longitude,borough,contributing_factor_vehicle_1,contributing_factor_vehicle_2,contributing_factor_vehicle_3,contributing_factor_vehicle_4,contributing_factor_vehicle_5,number_of_persons_injured,number_of_persons_killed"
  page=100000; offset=0; rm -f data/collisions.csv.tmp
  while :; do
    curl -fsSG --compressed --retry 5 --retry-all-errors -o data/page.tmp \
      "https://data.cityofnewyork.us/resource/h9gi-nx95.csv" \
      --data-urlencode "\$select=$cols" --data-urlencode "\$order=collision_id" \
      --data-urlencode "\$limit=$page" --data-urlencode "\$offset=$offset"
    rows=$(($(wc -l < data/page.tmp) - 1))
    [ "$offset" -eq 0 ] && cat data/page.tmp >> data/collisions.csv.tmp || tail -n +2 data/page.tmp >> data/collisions.csv.tmp
    echo "  offset $offset: $rows rows"
    [ "$rows" -lt "$page" ] && break
    offset=$((offset + page))
  done
  rm -f data/page.tmp; mv data/collisions.csv.tmp data/collisions.csv
else
  echo "skip  data/collisions.csv (exists)"
fi

# Street Pavement Ratings (NYC DOT, NYC Open Data 6yyb-pb25)
fetch "https://data.cityofnewyork.us/api/views/6yyb-pb25/rows.csv?accessType=DOWNLOAD" data/pavement.csv

# NYC Street Centerline, CSCL (NYC Open Data inkn-q76z); shapefile export has a random
# geo_export_<uuid> name, so normalize it to cscl.*
if [ ! -s data/cscl/cscl.shp ]; then
  echo "fetch data/cscl/cscl.shp"
  curl -fsSL --retry 3 -o data/cscl.zip "https://data.cityofnewyork.us/api/geospatial/inkn-q76z?method=export&format=Shapefile"
  unzip -oq data/cscl.zip -d data/cscl
  for f in data/cscl/geo_export_*; do mv "$f" "data/cscl/cscl.${f##*.}"; done
  rm data/cscl.zip
else
  echo "skip  data/cscl/cscl.shp (exists)"
fi
echo "done"
