#!/bin/bash
set -euxo pipefail

# Runs on every boot, so a restarted instance gets a fresh timer too.
cat > /var/lib/cloud/scripts/per-boot/autostop.sh <<'EOF'
#!/bin/bash
shutdown -h +$((${max_hours} * 60))
EOF
chmod +x /var/lib/cloud/scripts/per-boot/autostop.sh
/var/lib/cloud/scripts/per-boot/autostop.sh

dnf install -y docker unzip
mkdir -p /usr/local/lib/docker/cli-plugins
curl -fsSL https://github.com/docker/compose/releases/download/v2.29.7/docker-compose-linux-x86_64 \
  -o /usr/local/lib/docker/cli-plugins/docker-compose
chmod +x /usr/local/lib/docker/cli-plugins/docker-compose
systemctl enable --now docker

cat > /usr/local/bin/deploy-clickstream <<'EOF'
#!/bin/bash
set -euo pipefail
rm -rf /opt/clickstream && mkdir -p /opt/clickstream && cd /opt/clickstream
aws s3 cp s3://${bucket}/deploy/app.zip /tmp/app.zip --region ${region}
unzip -q /tmp/app.zip
printf 'LAKE_BUCKET=%s\nAWS_REGION=%s\n' "${bucket}" "${region}" > .env
docker compose -f docker-compose.yml -f docker-compose.aws.yml up -d --build
EOF
chmod +x /usr/local/bin/deploy-clickstream
/usr/local/bin/deploy-clickstream
