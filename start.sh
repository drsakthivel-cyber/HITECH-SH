#!/bin/bash
echo "======================================================"
echo "  HIT Attendance & Marks System — Starting..."
echo "======================================================"
if [ -z "$DATABASE_URL" ]; then
  echo "  ERROR: DATABASE_URL is not set."
  echo "  This app stores all data in PostgreSQL."
  echo "  Run:  export DATABASE_URL=\"postgresql://user:pass@host:port/dbname\""
  echo "  then re-run this script. See INSTALL.md for details."
  echo "======================================================"
  exit 1
fi
IP=$(hostname -I 2>/dev/null | awk '{print $1}' || echo "YOUR_IP")
echo "  Staff open this URL : http://${IP}:5000"
echo "  Admin login         : admin / admin123"
echo "  Staff login         : staff1 / staff123"
echo "======================================================"
cd "$(dirname "$0")"
python3 server.py
