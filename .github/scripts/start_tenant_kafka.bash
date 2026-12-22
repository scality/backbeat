#!/bin/bash
# Makes the certificates of the tenant Kafka, starts it, and waits until it
# answers. It writes TENANT_KAFKA_DIR, the folder of the certificates, to the
# environment file of the job.

set -eu -o pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
dir=$(mktemp -d)
# The broker runs as another user in the container, and must enter the folder.
chmod 755 "$dir"
cd "$dir"

# Two authorities: the broker trusts the first, and the second signs nothing
# that it trusts, so a client that trusts it must refuse the broker.
for ca in ca other-ca; do
    openssl req -quiet -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=${ca}" \
        -keyout "${ca}.key" -out "${ca}.crt"
done

# issue <name> <subject> <extensions>
issue() {
    openssl req -quiet -newkey rsa:2048 -nodes -subj "$2" -keyout "$1.key" -out "$1.csr"
    printf '%s\n' "$3" > "$1.ext"
    openssl x509 -req -in "$1.csr" -CA ca.crt -CAkey ca.key -CAcreateserial -days 2 \
        -extfile "$1.ext" -out "$1.crt"
}
issue broker /CN=localhost 'subjectAltName=DNS:localhost,IP:127.0.0.1'
issue client /CN=tenant-client 'extendedKeyUsage=clientAuth'

# The broker reads a PEM keystore: its key in PKCS#8 form, then its certificate.
{
    openssl pkcs8 -topk8 -nocrypt -in broker.key
    cat broker.crt
} > broker-keystore.pem
chmod 644 ./*.pem ./*.crt

export TENANT_KAFKA_DIR="$dir"
docker compose -f "${root}/dockerfiles/tenant-kafka/docker-compose.yaml" up -d --quiet-pull --wait

echo "TENANT_KAFKA_DIR=${dir}" >> "${GITHUB_ENV:-/dev/stdout}"
