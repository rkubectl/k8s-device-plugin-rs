#!/usr/bin/env bash
# Generate short-lived fixture credentials in a new, private directory.
set -euo pipefail
umask 077
mkdir "$1"
cd "$1"
openssl req -x509 -newkey rsa:2048 -nodes -days 2 \
    -subj /CN=fabric-test -addext basicConstraints=critical,CA:TRUE \
    -keyout ca.key -out ca.crt
openssl req -newkey rsa:2048 -nodes \
    -subj /CN=broker.fabric-system.svc -keyout tls.key -out tls.csr
printf '%s\n' 'subjectAltName=DNS:broker.fabric-system.svc,IP:127.0.0.1' \
    'extendedKeyUsage=serverAuth' > extensions
openssl x509 -req -in tls.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
    -days 1 -extfile extensions -out tls.crt
