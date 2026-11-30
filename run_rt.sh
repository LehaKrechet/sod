#!/usr/bin/env bash
set -uo pipefail

BIN="${1:-./build/sod_multicast}"
CONFIG="${2:-./config.ini}"

if [[ ! -x "$BIN" && -x "./sod_multicast" ]]; then
    BIN="./sod_multicast"
fi

if [[ ! -x "$BIN" ]]; then
    echo "Ошибка: исполняемый файл '$BIN' не найден." >&2
    exit 1
fi

if [[ ! -f "$CONFIG" ]]; then
    echo "Ошибка: файл конфигурации '$CONFIG' не найден." >&2
    exit 1
fi

if [[ $EUID -ne 0 ]]; then
    exec sudo bash "$0" "$BIN" "$CONFIG"
fi

CFG_CPU="$(awk -F'=' '
    {
        sub(/#.*/, "", $0)
        gsub(/^[ \t]+|[ \t]+$/, "", $1)
        if ($1 == "cpu_affinity") {
            gsub(/^[ \t\r]+|[ \t\r]+$/, "", $2)
            print $2
            exit
        }
    }
' "$CONFIG")"
CFG_CPU="${CFG_CPU:-2}"

declare -A ORIG_GOVERNOR
declare -A ORIG_SYSCTL
OFFLINED_SIBLINGS=()
ORIG_THP_ENABLED=""
ORIG_THP_DEFRAG=""
CLEANED_UP=0

cleanup() {
    if [[ $CLEANED_UP -eq 1 ]]; then
        return
    fi
    CLEANED_UP=1
    set +e

    # 1. Закрываем /dev/cpu_dma_latency -> разрешаем штатные C-states
    exec 3>&- 2>/dev/null

    # 2. Включаем обратно SMT-близнецов
    for sib in "${OFFLINED_SIBLINGS[@]}"; do
        echo 1 > "/sys/devices/system/cpu/cpu${sib}/online" 2>/dev/null
    done

    # 3. Возвращаем CPU governor
    for gov_file in "${!ORIG_GOVERNOR[@]}"; do
        echo "${ORIG_GOVERNOR[$gov_file]}" > "$gov_file" 2>/dev/null
    done

    # 4. Возвращаем THP
    if [[ -n "$ORIG_THP_ENABLED" && -w /sys/kernel/mm/transparent_hugepage/enabled ]]; then
        echo "$ORIG_THP_ENABLED" > /sys/kernel/mm/transparent_hugepage/enabled 2>/dev/null
    fi
    if [[ -n "$ORIG_THP_DEFRAG" && -w /sys/kernel/mm/transparent_hugepage/defrag ]]; then
        echo "$ORIG_THP_DEFRAG" > /sys/kernel/mm/transparent_hugepage/defrag 2>/dev/null
    fi

    # 5. Возвращаем sysctl
    for key in "${!ORIG_SYSCTL[@]}"; do
        sysctl -w "${key}=${ORIG_SYSCTL[$key]}" >/dev/null 2>&1
    done

    echo "[RESTORE] Все параметры ядра, SMT и энергосбережения возвращены в исходное состояние."
}

trap cleanup EXIT INT TERM

# 1. Блокируем глубокие C-states (держим C0)
if [[ -w /dev/cpu_dma_latency ]]; then
    exec 3>/dev/cpu_dma_latency
    printf '\x00\x00\x00\x00' >&3
fi

# 2. Отключаем SMT-близнеца (Hyper-Threading) для целевого ядра
SIB_FILE="/sys/devices/system/cpu/cpu${CFG_CPU}/topology/thread_siblings_list"
if [[ "$CFG_CPU" -ge 0 && -f "$SIB_FILE" ]]; then
    # Разворачиваем списки вида "2,6" или "2-3"
    SIBLINGS=$(tr ',' '\n' < "$SIB_FILE" | awk -F'-' '{
        if (NF == 2) { for (i=$1; i<=$2; i++) print i }
        else print $1
    }')
    for sib in $SIBLINGS; do
        if [[ "$sib" != "$CFG_CPU" && -w "/sys/devices/system/cpu/cpu${sib}/online" ]]; then
            if [[ "$(cat "/sys/devices/system/cpu/cpu${sib}/online")" == "1" ]]; then
                echo 0 > "/sys/devices/system/cpu/cpu${sib}/online" 2>/dev/null && OFFLINED_SIBLINGS+=("$sib")
            fi
        fi
    done
fi

# 3. Максимальная частота CPU
for gov_file in /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor; do
    if [[ -f "$gov_file" ]]; then
        ORIG_GOVERNOR["$gov_file"]="$(cat "$gov_file")"
        echo "performance" > "$gov_file" 2>/dev/null || true
    fi
done

# 4. Отключаем Transparent Huge Pages (защита от пауз дефрагментации памяти)
if [[ -w /sys/kernel/mm/transparent_hugepage/enabled ]]; then
    ORIG_THP_ENABLED="$(awk '{for(i=1;i<=NF;i++) if($i ~ /^\[.*\]$/) {gsub(/[\[\]]/,"",$i); print $i}}' /sys/kernel/mm/transparent_hugepage/enabled)"
    echo never > /sys/kernel/mm/transparent_hugepage/enabled 2>/dev/null || true
fi
if [[ -w /sys/kernel/mm/transparent_hugepage/defrag ]]; then
    ORIG_THP_DEFRAG="$(awk '{for(i=1;i<=NF;i++) if($i ~ /^\[.*\]$/) {gsub(/[\[\]]/,"",$i); print $i}}' /sys/kernel/mm/transparent_hugepage/defrag)"
    echo never > /sys/kernel/mm/transparent_hugepage/defrag 2>/dev/null || true
fi

# 5. Тонкая настройка ядра без net.core.busy_poll
SYSCTL_TARGETS=(
    "kernel.sched_rt_runtime_us=-1"
    "kernel.nmi_watchdog=0"
    "kernel.watchdog=0"
    "kernel.numa_balancing=0"
    "vm.stat_interval=60"
    "net.core.rmem_max=16777216"
    "net.core.wmem_max=16777216"
    "net.core.netdev_max_backlog=16384"
)

for entry in "${SYSCTL_TARGETS[@]}"; do
    key="${entry%%=*}"
    val="${entry#*=}"
    if cur="$(sysctl -n "$key" 2>/dev/null)"; then
        ORIG_SYSCTL["$key"]="$cur"
        sysctl -w "${key}=${val}" >/dev/null 2>&1 || true
    fi
done

# 6. Запуск приложения (начинаем на служебном ядре 0, main сам перенесет рабочий поток на CFG_CPU)
if [[ "$CFG_CPU" -gt 0 ]]; then
    taskset -c 0 "$BIN" "$CONFIG"
else
    "$BIN" "$CONFIG"
fi