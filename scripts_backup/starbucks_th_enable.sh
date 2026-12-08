#!/bin/bash

# Check if running as root
if [ "$EUID" -ne 0 ]; then
  echo "Error: Please run with sudo (e.g., sudo ./fix-wifi.sh)"
  exit 1
fi

# 1. Clear hardcoded DNS
resolvectl revert wlp0s20f3

# 2. Restart network services
systemctl restart NetworkManager

# 3. Open portal trigger site as normal user
SUDO_USER=${SUDO_USER:-$USER}
sudo -u "$SUDO_USER" xdg-open http://neverssl.com &>/dev/null &

echo "Done! Opening portal page..."
