#!/usr/bin/env bash
# Image test: verify each backbeat service gets to drain on SIGTERM.
#
# Services are started with `npm run <script>` through the image entrypoint,
# like in deployments. The script's entry file is replaced by a stub which
# takes a few seconds to "drain" before exiting 0, so the check covers the
# signal path (tini, npm, shell) and not the services themselves.
#
# Fails if the stub does not receive exactly one SIGTERM, or if the container
# exits before the drain completes.
#
# Usage: check_image_graceful_shutdown.sh <image-ref>
set -euo pipefail

IMAGE="$1"
STUB="$(cd "$(dirname "$0")" && pwd)/graceful_shutdown_stub.js"

CONTAINER=""
cleanup() {
    if [[ -n "${CONTAINER}" ]]; then
        docker rm -f "${CONTAINER}" > /dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

PACKAGE_JSON=$(docker run --rm --entrypoint cat "${IMAGE}" package.json)
SCRIPTS=$(jq -r '.scripts | to_entries[] | select(.value | test("\\bnode ")) | .key' <<< "${PACKAGE_JSON}")

failed=()
for script in ${SCRIPTS}; do
    entry=$(jq -r --arg s "${script}" '.scripts[$s] | capture("\\bnode (?<f>\\S+)").f' <<< "${PACKAGE_JSON}")

    CONTAINER=$(docker run -d -v "${STUB}:/usr/src/app/${entry}:ro" "${IMAGE}" npm run "${script}")

    for _ in $(seq 1 30); do
        grep -q 'stub: started' <<< "$(docker logs "${CONTAINER}" 2>&1)" && break
        sleep 1
    done

    docker stop -t 30 "${CONTAINER}" > /dev/null
    exit_code=$(docker inspect -f '{{.State.ExitCode}}' "${CONTAINER}")
    logs=$(docker logs "${CONTAINER}" 2>&1)
    sigterms=$(grep -c 'stub: SIGTERM' <<< "${logs}" || true)
    drained=$(grep -c 'stub: drained' <<< "${logs}" || true)
    docker rm -f "${CONTAINER}" > /dev/null
    CONTAINER=""

    if [[ "${exit_code}" == 0 && "${sigterms}" == 1 && "${drained}" == 1 ]]; then
        echo "OK: ${script}"
    else
        echo "FAIL: ${script} (exit code ${exit_code}, ${sigterms} SIGTERM, drained ${drained})"
        echo "${logs}"
        failed+=("${script}")
    fi
done

if [[ ${#failed[@]} -gt 0 ]]; then
    echo "graceful shutdown broken in ${IMAGE} for: ${failed[*]}"
    exit 1
fi
echo "OK: all services in ${IMAGE} drain on SIGTERM"
