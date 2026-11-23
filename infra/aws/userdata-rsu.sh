#!/bin/bash
# EC2 user data for an RSU instance. bootstrap.py replaces __RSU_ID__ with rsu-1 or rsu-2.
# Installs Docker and /opt/v2x/deploy.sh <image tag>, which CI (or you) runs through SSM.
dnf install -y docker
systemctl enable --now docker
mkdir -p /opt/v2x
echo 'RSU_ID="__RSU_ID__"' > /opt/v2x/rsu.env
cat > /opt/v2x/deploy.sh <<'EOS'
#!/bin/bash
set -euo pipefail
TAG="$1"; REGION=us-east-1
. /opt/v2x/rsu.env
REG=$(aws sts get-caller-identity --query Account --output text).dkr.ecr.$REGION.amazonaws.com
aws ecr get-login-password --region $REGION | docker login --username AWS --password-stdin $REG
docker pull $REG/v2x-rsu:$TAG
docker rm -f v2x-rsu 2>/dev/null || true
# PUBLIC_HOST is not passed on purpose: the RSU reads the public IP from the instance metadata every time the
# container starts, so after a Learner Lab stop/start (new IP) it subscribes to SNS with the right address.
docker run -d --name v2x-rsu --restart unless-stopped -p 1883:1883 -p 8080:8080 \
  -e RSU_ID=$RSU_ID -e AWS_DEFAULT_REGION=$REGION $REG/v2x-rsu:$TAG
for i in $(seq 1 30); do curl -sf localhost:8080/health && echo && exit 0; sleep 2; done
echo "health check failed"; docker logs --tail 50 v2x-rsu; exit 1
EOS
chmod +x /opt/v2x/deploy.sh
