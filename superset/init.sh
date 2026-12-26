#!/bin/bash

set -e

echo "Initializing Superset database..."

superset db upgrade

echo "Creating admin user..."

superset fab create-admin \
    --username "$SUPERSET_ADMIN" \
    --firstname Air \
    --lastname Sense \
    --email "$SUPERSET_ADMIN_EMAIL" \
    --password "$SUPERSET_ADMIN_PASSWORD"

echo "Initializing Superset..."

superset init

echo "Superset initialized successfully."
