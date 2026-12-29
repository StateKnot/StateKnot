#!/usr/bin/env bash
# Copyright 2026 StateKnot contributors
# SPDX-License-Identifier: Apache-2.0
# See docs/artifact-storage.md for required inputs and metric scope.
set -euo pipefail
: "${OWNER:?}" "${REGION:?}" "${BUCKET:?}" "${STORAGE_TYPES:?}" "${EVIDENCE_DIR:?}"
: "${START_DAY:?}" "${END_DAY:?}" "${MAX_BYTE_GROWTH:?}" "${MAX_OBJECT_GROWTH:?}"
umask 077
mkdir -- "$EVIDENCE_DIR"
cd -- "$EVIDENCE_DIR"
cli=(aws --region "$REGION" --no-cli-pager --output json)
"${cli[@]}" sts get-caller-identity > caller.json
jq -e --arg owner "$OWNER" '.Account == $owner' caller.json >/dev/null
"${cli[@]}" s3api head-bucket --bucket "$BUCKET" --expected-bucket-owner "$OWNER" > bucket.json
jq -e --arg region "$REGION" '.BucketRegion == $region' bucket.json >/dev/null

# Leave ListMetrics pagination enabled so the CLI retrieves every page.
"${cli[@]}" cloudwatch list-metrics --namespace AWS/S3 --metric-name BucketSizeBytes \
  --dimensions "Name=BucketName,Value=$BUCKET" --no-include-linked-accounts > published.json
jq --arg bucket "$BUCKET" --argjson types "$STORAGE_TYPES" '
  def series($id; $metric; $storage; $unit):
    {Id:$id, MetricStat:{Period:86400, Stat:"Average", Unit:$unit,
      Metric:{Namespace:"AWS/S3", MetricName:$metric, Dimensions:[
        {Name:"BucketName",Value:$bucket}, {Name:"StorageType",Value:$storage}]}}};
  def byte_type: type == "string" and test("^[A-Za-z0-9]+$") and . != "AllStorageTypes";
  if ($types | type != "array" or length == 0 or length != (unique|length) or any(.[]; byte_type|not))
  then error("invalid StorageType list") else . end |
  if .NextToken != null or (.Metrics|type != "array" or length == 0)
  then error("incomplete bucket metric inventory") else . end |
  [.Metrics[] | (.Dimensions | sort_by(.Name)) as $dims |
    if .Namespace != "AWS/S3" or .MetricName != "BucketSizeBytes" or
       ($dims|map(.Name)) != ["BucketName","StorageType"] or
       $dims[0].Value != $bucket or ($dims[1].Value|byte_type|not)
    then error("unexpected published metric") else $dims[1].Value end] as $published |
  if ($published|sort) != ($types|sort)
  then error("declared types must match published types: " + ($published|sort|join(","))) else . end |
  # Probe all documented general purpose bucket byte dimensions, including storage overhead.
  # A new series can be readable in GetMetricData before it appears in ListMetrics.
  ["DeepArchiveObjectOverhead","DeepArchiveS3ObjectOverhead","DeepArchiveStagingStorage","DeepArchiveStorage",
   "GlacierInstantRetrievalStorage","GlacierIRSizeOverhead","GlacierObjectOverhead",
   "GlacierS3ObjectOverhead","GlacierStagingStorage","GlacierStorage",
   "IntAAObjectOverhead","IntAAS3ObjectOverhead","IntDAAObjectOverhead","IntDAAS3ObjectOverhead",
   "IntelligentTieringAAStorage","IntelligentTieringAIAStorage","IntelligentTieringDAAStorage",
   "IntelligentTieringFAStorage","IntelligentTieringIAStorage","OneZoneIASizeOverhead","OneZoneIAStorage",
   "ReducedRedundancyStorage","StandardIAObjectOverhead","StandardIASizeOverhead",
   "StandardIAStorage","StandardStorage"] as $catalogue |
  [series("objects"; "NumberOfObjects"; "AllStorageTypes"; "Count")] +
  ($types | to_entries | map(series("bytes\(.key)"; "BucketSizeBytes"; .value; "Bytes"))) +
  (($catalogue - $types) | to_entries | map(series("probe\(.key)"; "BucketSizeBytes"; .value; "Bytes")))
  ' published.json > queries.json

"${cli[@]}" cloudwatch get-metric-data --no-paginate --scan-by TimestampAscending \
  --metric-data-queries file://queries.json --start-time "${START_DAY}T00:00:00Z" \
  --end-time "${END_DAY}T00:00:00Z" > samples.json
jq --slurpfile queries queries.json --arg owner "$OWNER" --arg region "$REGION" --arg bucket "$BUCKET" \
   --argjson types "$STORAGE_TYPES" --arg start "$START_DAY" --arg end "$END_DAY" \
   --argjson byteLimit "$MAX_BYTE_GROWTH" --argjson objectLimit "$MAX_OBJECT_GROWTH" '
  def exact: type == "number" and . >= 0 and . <= 9007199254740991 and . == floor;
  def midnight: . + "T00:00:00Z" | fromdateiso8601;
  ($start|midnight) as $first | ($end|midnight) as $stop |
  if ($first | strftime("%Y-%m-%d")) != $start or ($stop | strftime("%Y-%m-%d")) != $end or
     $stop - $first < 172800 or $first < now - 14*86400 or $stop > now - 900 or
     ([$byteLimit,$objectLimit] | all(.[]; exact) | not)
  then error("invalid daily window or budgets") else . end |
  [range($first;$stop;86400) | strftime("%Y-%m-%d")] as $days |
  .MetricDataResults as $series |
  if .NextToken != null or (.Messages|length) != 0 or (($series|map(.Id)|sort) != ($queries[0]|map(.Id)|sort))
  then error("incomplete query results") else . end |
  [$series[] |
    if .StatusCode != "Complete" or (.Messages|length) != 0 or (.Timestamps|type) != "array"
       or (.Values|type) != "array" or (.Timestamps|length) != (.Values|length)
    then error("incomplete or invalid series: " + .Id) else . end |
    if (.Id|startswith("probe")) then
      if (.Values|length) > 0 then error("undeclared storage dimension has samples: " + .Id) else empty end
    elif (.Values|length) != ($days|length) or (all(.Values[]; exact)|not)
    then error("incomplete or invalid daily samples: " + .Id) else . end |
    . as $r | [range(0;$days|length) as $i |
      {day:($r.Timestamps[$i] | sub("(\\.[0-9]+)?(Z|\\+00:00)$";"Z") | fromdateiso8601 | strftime("%Y-%m-%d")),
       value:$r.Values[$i]}] | sort_by(.day) |
    if map(.day) != $days then error("missing or duplicate UTC day") else . end |
    {id:$r.Id, values:map(.value)}] as $rows |
  [range(0;$days|length) as $i |
    {day:$days[$i],objects:($rows[] | select(.id=="objects") | .values[$i]),
     bytes:([$rows[] | select(.id!="objects") | .values[$i]] | add)}] as $daily |
  if (all($daily[].bytes; exact)|not) then error("bucket bytes exceed exact range") else . end |
  {scope:"declared-bucket-daily-series",owner:$owner,region:$region,bucket:$bucket,
   storage_types:$types,start_day:$start,end_day_exclusive:$end,daily:$daily,max_byte_growth:$byteLimit,max_object_growth:$objectLimit,
   passed:all($daily[]; .bytes - $daily[0].bytes <= $byteLimit and
                        .objects - $daily[0].objects <= $objectLimit)}' samples.json > report.json
jq -e '.passed == true' report.json
