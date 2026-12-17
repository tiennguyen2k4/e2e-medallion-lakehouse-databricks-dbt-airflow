#!/bin/sh
set -eu

# TODO(security): In production, configure MinIO with TLS (https://) and rotate credentials via Vault/KMS.

: "${MINIO_ROOT_USER:?MINIO_ROOT_USER is required}"
: "${MINIO_ROOT_PASSWORD:?MINIO_ROOT_PASSWORD is required}"
: "${MINIO_APP_USER:?MINIO_APP_USER is required}"
: "${MINIO_APP_PASSWORD:?MINIO_APP_PASSWORD is required}"

BUCKET_BRONZE="${MINIO_BUCKET_BRONZE:-bronze}"
BUCKET_SILVER="${MINIO_BUCKET_SILVER:-silver}"
BUCKET_GOLD="${MINIO_BUCKET_GOLD:-gold}"

MC="$(command -v mc || command -v mcli)"

"${MC}" alias set local http://minio:9000 "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}"

for bucket in "${BUCKET_BRONZE}" "${BUCKET_SILVER}" "${BUCKET_GOLD}"; do
  "${MC}" mb --ignore-existing "local/${bucket}"
  "${MC}" version enable "local/${bucket}"
  echo "Ensured MinIO bucket '${bucket}' with versioning enabled."
done

cat >/tmp/shopflow-rw-policy.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket",
        "s3:GetBucketLocation",
        "s3:ListBucketVersions"
      ],
      "Resource": [
        "arn:aws:s3:::${BUCKET_BRONZE}",
        "arn:aws:s3:::${BUCKET_SILVER}",
        "arn:aws:s3:::${BUCKET_GOLD}"
      ]
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:GetObjectVersion"
      ],
      "Resource": [
        "arn:aws:s3:::${BUCKET_BRONZE}/*",
        "arn:aws:s3:::${BUCKET_SILVER}/*",
        "arn:aws:s3:::${BUCKET_GOLD}/*"
      ]
    }
  ]
}
EOF

"${MC}" admin policy create local shopflow-lakehouse-rw /tmp/shopflow-rw-policy.json
rm -f /tmp/shopflow-rw-policy.json

"${MC}" admin user add local "${MINIO_APP_USER}" "${MINIO_APP_PASSWORD}"
if ! "${MC}" admin user info local "${MINIO_APP_USER}" | grep -q "shopflow-lakehouse-rw"; then
  "${MC}" admin policy attach local shopflow-lakehouse-rw --user "${MINIO_APP_USER}"
fi

echo "MinIO Medallion buckets (${BUCKET_BRONZE}, ${BUCKET_SILVER}, ${BUCKET_GOLD}) and least-privilege user '${MINIO_APP_USER}' are ready."
