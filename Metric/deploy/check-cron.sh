#!/bin/sh
# Checks the schedule the container will run, without spending a search:
#   docker compose run --rm metric sh /root/WebSearchEngine/Metric/deploy/check-cron.sh
set -eu
name=${METRIC_CRONTAB:-crontab}
file=/etc/supercronic/$name
supercronic -test "$file"
jobs=$(grep -v '^[[:space:]]*#' "$file" | grep -v '^[[:space:]]*$')
creates=$(printf '%s\n' "$jobs" | grep -c -- '--create' || true)
runners=$(printf '%s\n' "$jobs" | grep -c 'run_golden.py' || true)
measures=$(printf '%s\n' "$jobs" | grep -c 'measure_golden.py' || true)
echo "$name: $creates measure.py --create jobs, $runners course runner jobs, $measures course measure jobs"
case $name in
  crontab)
    [ "$creates" -eq 2 ] && [ "$runners" -eq 0 ] && [ "$measures" -eq 0 ] || { echo "FAIL: expected 2 default golden jobs"; exit 1; } ;;
  crontab.course-*)
    [ "$creates" -eq 0 ] && [ "$runners" -eq 1 ] && [ "$measures" -eq 1 ] ||
      { echo "FAIL: expected only the course runner, with its measure in the same job"; exit 1; }
    command -v flock >/dev/null || { echo "FAIL: no flock for the dashboard copy"; exit 1; }
    state=${GOLDEN_COURSE_STATE:?the course runner needs GOLDEN_COURSE_STATE}
    [ -d "$state" ] && [ -w "$state" ] || { echo "FAIL: $state is not a writable directory"; exit 1; }
    ls "$state"
    # --preview checks DATES and prints the schedule: read it against the plan.
    /root/system-venv/bin/python3 /root/WebSearchEngine/Metric/deploy/course/run_golden.py --preview ||
      { echo "FAIL: the runner's DATES are invalid"; exit 1; }
    /root/system-venv/bin/python3 /root/WebSearchEngine/Metric/deploy/course/measure_golden.py --help >/dev/null ||
      { echo "FAIL: the measure job does not start"; exit 1; } ;;
  *)
    echo "FAIL: unknown crontab $name"; exit 1 ;;
esac
echo OK
