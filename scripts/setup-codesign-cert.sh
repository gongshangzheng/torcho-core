#!/bin/bash
#
# Creates a self-signed local Code Signing certificate in the user's default
# (login) keychain so scripts/install-local.sh produces builds with a stable
# Developer ID-like identity. That prevents macOS TCC from forgetting
# Torcho Core.app across rebuilds on removable volumes.
#
set -euo pipefail

CERT_NAME="${TORCHO_CODESIGN_IDENTITY:-Torcho Local Dev}"
case "$CERT_NAME" in
    ''|*$'\n'*|*$'\r'*|*\"*|*\'*)
        echo 'TORCHO_CODESIGN_IDENTITY must not be empty or contain newlines or quotes.' >&2
        exit 1
        ;;
esac

KEYCHAIN=""
if default_keychain=$(security default-keychain -d user 2>/dev/null); then
    # security prints an indented, quoted path. Preserve spaces in the path.
    read -r KEYCHAIN <<< "$default_keychain"
    KEYCHAIN=${KEYCHAIN#\"}
    KEYCHAIN=${KEYCHAIN%\"}
fi
KEYCHAIN="${KEYCHAIN:-$HOME/Library/Keychains/login.keychain-db}"

trust_guidance() {
    echo 'Manual trust steps (Keychain Access):' >&2
    echo "  1. Open Keychain Access and select the login keychain in $KEYCHAIN." >&2
    echo "  2. Find \"$CERT_NAME\", open it, expand Trust, and set Trust > Code Signing to Always Trust." >&2
    echo '  3. Confirm the trust change when prompted, then rerun this script.' >&2
    echo 'Verify with:' >&2
    echo "  security find-identity -v -p codesigning | grep -F '\"$CERT_NAME\"'" >&2
    echo 'Alternative (export the certificate first, then trust it in the login keychain only):' >&2
    echo "  security export -k \"$KEYCHAIN\" -t certs -c \"$CERT_NAME\" -f /tmp/torcho-local-dev.cer" >&2
    echo "  security add-trusted-cert -p codeSign -k \"$KEYCHAIN\" /tmp/torcho-local-dev.cer" >&2
}

identities=$(security find-identity -v -p codesigning)
if existing=$(grep -F -- "\"$CERT_NAME\"" <<< "$identities"); then
    echo "Code signing identity \"$CERT_NAME\" already exists:"
    printf '%s\n' "$existing"
    echo 'Reusing it; nothing was changed.'
    exit 0
fi

if security find-certificate -c "$CERT_NAME" "$KEYCHAIN" >/dev/null 2>&1; then
    printf 'A certificate matching "%s" already exists in %s, but no valid signing identity was found.\n' "$CERT_NAME" "$KEYCHAIN" >&2
    echo 'No keypair was imported. Verify the certificate and its private key (the private key must be in the same keychain).' >&2
    trust_guidance
    exit 1
fi

umask 077
TMP_DIR="$(mktemp -d)"
cleanup() {
    rm -rf "$TMP_DIR"
}
trap cleanup EXIT

# Quote the common name in the config and escape OpenSSL's expansion syntax.
COMMON_NAME=${CERT_NAME//\\/\\\\}
COMMON_NAME=${COMMON_NAME//\$/\\$}
cat > "$TMP_DIR/openssl.cnf" <<EOF
[ req ]
default_bits       = 2048
distinguished_name = req_distinguished_name
x509_extensions    = v3_codesign
prompt             = no

[ req_distinguished_name ]
CN = "$COMMON_NAME"

[ v3_codesign ]
basicConstraints = critical, CA:FALSE
keyUsage         = critical, digitalSignature
extendedKeyUsage = critical, codeSigning
subjectKeyIdentifier = hash
EOF

/usr/bin/openssl req -x509 -newkey rsa:2048 -nodes -days 3650 \
    -config "$TMP_DIR/openssl.cnf" \
    -keyout "$TMP_DIR/key.pem" \
    -out "$TMP_DIR/cert.pem"

/usr/bin/openssl x509 -outform der -in "$TMP_DIR/cert.pem" -out "$TMP_DIR/cert.cer"

/usr/bin/openssl rand -hex 16 > "$TMP_DIR/pass"
/usr/bin/openssl pkcs12 -export \
    -inkey "$TMP_DIR/key.pem" \
    -in "$TMP_DIR/cert.pem" \
    -out "$TMP_DIR/cert.p12" \
    -passout file:"$TMP_DIR/pass"

security import "$TMP_DIR/cert.p12" -k "$KEYCHAIN" -P "$(<"$TMP_DIR/pass")" -T /usr/bin/codesign
# Trust only this certificate for code signing in the login keychain. This
# prompts for the login keychain password; it never touches the system keychain.
if ! security add-trusted-cert -p codeSign -k "$KEYCHAIN" "$TMP_DIR/cert.cer"; then
    echo "failed to trust \"$CERT_NAME\" for code signing in $KEYCHAIN." >&2
    trust_guidance
    exit 1
fi

if ! security find-identity -v -p codesigning | grep -F -- "\"$CERT_NAME\""; then
    echo "certificate \"$CERT_NAME\" was imported but is not yet a valid signing identity." >&2
    trust_guidance
    exit 1
fi
echo "Verified code signing identity \"$CERT_NAME\"."
echo ""
echo "Next steps (run once, in your own terminal):"
echo "  bash scripts/setup-codesign-cert.sh   # idempotent; safe to rerun"
echo "  bash scripts/install-local.sh"
