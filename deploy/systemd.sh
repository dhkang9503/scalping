#!/usr/bin/env bash
set -Eeuo pipefail
umask 077

root=$1
release=$2
target=$3
operation=$4
account=$(id -un)
service=scalping.service
unit_path=/etc/systemd/system/$service
unit_candidate="$release/$service"
marker='# Managed by dhkang9503/scalping'
expected_user='^[a-zA-Z_][a-zA-Z0-9_.-]*$'
expected_path='^/[a-zA-Z0-9_./-]+$'

[[ "$account" =~ $expected_user && "$root" =~ $expected_path && "$release" =~ $expected_path ]]
[[ "$target" == testnet || "$target" == live ]]
[[ "$operation" == prepare || "$operation" == start ]]
test -s "$root/.env"
chmod 600 "$root/.env"
install -d -m 700 "$root/data"
sudo -n true

previous_unit="$release/previous-unit"
previous_active=false
if sudo -n test -f "$unit_path"; then
    sudo -n cat "$unit_path" > "$previous_unit"
    if ! grep -Fqx "$marker" "$previous_unit"; then
        echo "An unmanaged $service already exists"
        exit 1
    fi
    if sudo -n systemctl is-active --quiet "$service"; then
        previous_active=true
    fi
fi

if command -v python3.12 >/dev/null && python3.12 -m venv "$release/.venv"; then
    "$release/.venv/bin/python" -m pip install --disable-pip-version-check -r "$release/requirements.txt"
else
    tools="$root/tools"
    install -d -m 700 "$tools"
    if [[ ! -x "$tools/uv" ]]; then
        curl -fsSL --retry 2 --max-time 60 https://astral.sh/uv/0.13.12/install.sh -o "$release/install-uv.sh"
        UV_UNMANAGED_INSTALL="$tools" sh "$release/install-uv.sh"
    fi
    "$tools/uv" venv --python 3.12 --managed-python "$release/.venv"
    "$tools/uv" pip install --python "$release/.venv/bin/python" -r "$release/requirements.txt"
fi

sudo -n systemd-run --quiet --wait --pipe --collect --uid="$account" \
    --property="WorkingDirectory=$release" --property="EnvironmentFile=$root/.env" \
    --property="Environment=STATE_DB=$root/data/state-bitget-$target.sqlite3" \
    "$release/.venv/bin/python" -m scalper --check-env "$target"

if [[ "$operation" == prepare ]]; then
    echo "Release staged and credentials verified for $target. Service start remains pending."
    exit 0
fi

cat > "$unit_candidate" <<UNIT
$marker
[Unit]
Description=BTCUSDT scalping service (Binance signals, Bitget execution)
Wants=network-online.target
After=network-online.target

[Service]
Type=notify
NotifyAccess=main
User=$account
WorkingDirectory=$release
EnvironmentFile=$root/.env
Environment=PYTHONUNBUFFERED=1
Environment=STATE_DB=$root/data/state-bitget-$target.sqlite3
ExecStart=$release/.venv/bin/python -m scalper --require-env $target
Restart=on-failure
RestartSec=5s
TimeoutStartSec=75s
UMask=0077
NoNewPrivileges=true

[Install]
WantedBy=multi-user.target
UNIT

sudo -n install -m 644 "$unit_candidate" "$unit_path"
sudo -n systemctl daemon-reload
if sudo -n systemctl restart "$service" && sudo -n systemctl is-active --quiet "$service"; then
    sudo -n systemctl enable "$service"
    invocation=$(sudo -n systemctl show "$service" --property=InvocationID --value)
    # Include the first periodic sync in the check. Only publish safe startup lines and counts.
    sleep 16
    sudo -n systemctl show "$service" --property=ActiveState,SubState,MainPID,NRestarts --no-pager
    if [[ -n "$invocation" ]]; then
        sudo -n journalctl -u "$service" "_SYSTEMD_INVOCATION_ID=$invocation" --no-pager -o cat |
            awk '
                / (Binance signal and Bitget market\/account streams are ready|Profit boost setting at startup: (on|off))$/ { print }
                / Max reentries at startup: active=[0-9]+ saved=[0-9]+ mode=(auto|entry_only)$/ { print }
                / Strategy (active|saved) entry=[0-9.]+ adds=[0-9]+ add_roe=-[0-9.]+ cap=[0-9.]+ stop=(limit_market|limit|market) primary=-[0-9.]+ fallback=-[0-9.]+$/ { print }
                / WARNING / { warnings++ }
                / (ERROR|CRITICAL) |Traceback \(most recent call last\)/ { errors++ }
                END { printf "Startup warnings=%d errors=%d\n", warnings, errors }
            '
        [[ $(sudo -n systemctl show "$service" --property=InvocationID --value) == "$invocation" ]]
    fi
    sudo -n systemctl is-active --quiet "$service"
    exit 0
fi

echo "Service startup failed. Check the private service journal."
sudo -n systemctl stop "$service" || true
if [[ -f "$previous_unit" ]]; then
    sudo -n install -m 644 "$previous_unit" "$unit_path"
else
    sudo -n rm -f "$unit_path"
fi
sudo -n systemctl daemon-reload
if [[ "$previous_active" == true ]]; then
    sudo -n systemctl start "$service"
fi
exit 1
