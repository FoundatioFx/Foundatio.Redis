#!/bin/bash
# Waits until every node of the Redis cluster is usable, not just reachable.
#
# Usage: wait-for-redis-cluster.sh host:port [host:port ...]
#
# `redis-cli --cluster create` assigns the slots first and configures the replicas last, so one node can
# report `cluster_state:ok` while the others have not converged (CLUSTERDOWN) or while future replicas are
# still primaries without slots (READONLY once clients have cached the wrong role).
# Exits 0 once all nodes agree in the same pass; exits 1 with the unmet conditions after the timeout.

set -u

timeout_seconds=${READY_TIMEOUT_SECONDS:-120}
nodes=("$@")
node_count=${#nodes[@]}
primary_count=$((node_count / 2))

if ((node_count == 0)); then
    echo "Usage: $0 host:port [host:port ...]" >&2
    exit 2
fi

query() {
    redis-cli -t 2 -h "${1%:*}" -p "${1#*:}" "${@:2}" 2>&1 | tr -d '\r'
}

# The node's view of the cluster without the parts that differ per node: id, role, primary id and slots.
topology() {
    query "$1" cluster nodes | awk '{ sub(/myself,/, "", $3); printf "%s %s %s", $1, $3, $4; for (i = 9; i <= NF; i++) printf " %s", $i; print "" }' | sort
}

# Prints what a node is still missing; prints nothing when the node is ready.
unmet_conditions() {
    local node=$1 info view replication expected

    if [[ $(query "$node" ping) != PONG ]]; then
        echo "a reply to PING"
        return
    fi

    info=$(query "$node" cluster info)
    for expected in cluster_state:ok cluster_slots_ok:16384 "cluster_known_nodes:$node_count" "cluster_size:$primary_count"; do
        grep -qx "$expected" <<<"$info" || echo "$expected"
    done

    view=$(topology "$node")
    if (($(awk '$2 == "master"' <<<"$view" | wc -l) != primary_count || $(awk '$2 == "slave"' <<<"$view" | wc -l) != node_count - primary_count)); then
        echo "$primary_count primaries and $((node_count - primary_count)) replicas without failure flags"
    fi
    [[ $view == "$(topology "${nodes[0]}")" ]] || echo "same topology as ${nodes[0]}"

    replication=$(query "$node" info replication)
    if grep -qx 'role:master' <<<"$replication"; then
        grep -qE '^slave0:.*state=online' <<<"$replication" || echo "replica online"
    else
        grep -qx 'master_link_status:up' <<<"$replication" || echo "master_link_status:up"
    fi
}

deadline=$((SECONDS + timeout_seconds))
declare -A last_result
while true; do
    pending=()
    for node in "${nodes[@]}"; do
        # Slow nodes can use up the time in the middle of a pass, so do not start another node after the deadline.
        # A node that is not checked again reports its last result.
        if ((SECONDS >= deadline)); then
            pending+=("$node was not checked again before the deadline, last result: ${last_result[$node]:-never checked}")
            continue
        fi

        unmet=$(unmet_conditions "$node" | paste -sd ',' -)
        last_result[$node]=${unmet:-ready}
        [[ -n $unmet ]] && pending+=("$node is waiting for: ${unmet//,/, }")
    done

    if ((${#pending[@]} == 0)); then
        echo "Redis cluster is ready: $node_count nodes, $primary_count primaries, all slots covered, all replicas in sync (${SECONDS}s)"
        exit 0
    fi

    if ((SECONDS >= deadline)); then
        echo "Redis cluster is not ready after ${timeout_seconds}s:" >&2
        printf '  %s\n' "${pending[@]}" >&2
        exit 1
    fi

    sleep 0.5
done
