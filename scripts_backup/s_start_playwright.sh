#!/usr/bin/env bash
set -e

systemctl --user start playwright-mcp
systemctl --user is-active playwright-mcp
