#!/bin/bash
# Harness instance bootstrap. Terraform template: region, name and bucket are substituted.
set -euxo pipefail

dnf install -y docker jq
systemctl enable --now docker

mkdir -p /opt/certs /var/lib/harness
chmod 700 /var/lib/harness
curl -fsSL -o /opt/certs/global-bundle.pem https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem

cat > /etc/harness.env <<'EOF'
export AWS_REGION=${region}
export NAME=${name}
export BUCKET=${bucket}
EOF

# ship.sh uploads harness.tgz, then runs this through SSM.
cat > /usr/local/bin/harness-update <<'EOF'
#!/bin/bash
set -euo pipefail
. /etc/harness.env
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
aws s3 cp --quiet "s3://$BUCKET/harness.tgz" "$tmp/harness.tgz"
rm -rf /opt/harness
mkdir -p /opt/harness
tar xzf "$tmp/harness.tgz" -C /opt/harness
docker build -q -t publisher-worker /opt/harness/worker
ln -sf /opt/harness/harness.sh /usr/local/bin/harness
echo "harness installed"
EOF
chmod +x /usr/local/bin/harness-update
