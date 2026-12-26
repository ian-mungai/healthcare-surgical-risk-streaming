#!/bin/bash
# Load the nftables table pod_guard: no packet from the k3s pod network reaches the host's Tailscale address, whichever port it asks for, and nothing that a pod
# starts reaches the address of the k3s bridge except TCP to PostgreSQL's port, to the port of the route to AIStor and to the port of the publisher route.
# Usage: pod_guard <rule-file> [<bridge-file>]
# Each file holds one line. The rule file holds the pod network and the Tailscale address. The bridge file holds the bridge address, PostgreSQL's port and, in the
# form that a deploy writes, the port of the route to AIStor and the port of the publisher route; an earlier record holds fewer ports and opens no other port. A new
# host has no bridge file until k3s has started, and the table then has the Tailscale chain only. Any other state of either file stops the load before nft runs.
# With no second argument the bridge file is the one named bridge beside the rule file: a boot unit from before the bridge record names the rule file only, and a
# deploy that stops after it replaced the loader leaves that unit for the next boot. The second chain is bridge_address, as nftables reserves the word bridge.
# The pinned k3s adds a new pod's network policy rules only after the pod can send, so the policy alone leaves a short gap at each new pod. Both chains exempt the
# loopback interface: the host's own packets to its addresses arrive there, also those that it sends from its address on the bridge, which lies in the pod network.
# A pod's packets never arrive there. Besides loopback, which exists from the start of the boot, the rules match no interface and no cgroup, so they load before
# k3s makes its bridge and no later start of a service makes them stale. Both prerouting chains run before destination address translation, so they see the address
# that the pod asked for. The bridge_address chain also runs after connection tracking, which the raw priority does not: the host connects to pods from the bridge
# address, as the kubelet's health checks do, and each reply goes from the pod network to that address.
set -euo pipefail

rule_file=${1:?usage: pod_guard <rule-file> [<bridge-file>]}
bridge_file=${2:-$(dirname -- "$rule_file")/bridge}
octet='(25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])'
ipv4_form="($octet\\.){3}$octet"
network_form="$ipv4_form/([89]|[12][0-9]|3[0-2])"
tailscale_form="100\\.(6[4-9]|[7-9][0-9]|1[01][0-9]|12[0-7])(\\.$octet){2}"
port_form='[1-9][0-9]{0,4}'

# The mark keeps the file's last line ends, which a command substitution drops.
read_record() {
  record=$(cat -- "$1" && printf x)
  record=${record%x}
}

refuse() {
  echo "pod_guard: refusing the $1 in $2" >&2
  exit 2
}

read_record "$rule_file"
[[ "$record" =~ ^$network_form\ $tailscale_form$'\n'$ ]] || refuse rule "$rule_file"
rule=${record%$'\n'}
network=${rule% *}

bridge_chain=
# Only a bridge file that is not there at all is left out. A link that points nowhere is there, and reading it fails.
if [[ -e "$bridge_file" || -L "$bridge_file" ]]; then
  read_record "$bridge_file"
  [[ "$record" =~ ^$ipv4_form\ $port_form(\ $port_form(\ $port_form)?)?$'\n'$ ]] || refuse "bridge record" "$bridge_file"
  read -r -a words <<<"${record%$'\n'}"
  accepts=
  for number in "${words[@]:1}"; do
    ((number <= 65535)) || refuse "bridge record" "$bridge_file"
    printf -v accepts '%s\t\t%s tcp dport %s accept\n' "$accepts" "iif != lo ip saddr $network ip daddr ${words[0]}" "$number"
  done
  match="iif != lo ip saddr $network ip daddr ${words[0]}"
  printf -v bridge_chain '\tchain bridge_address {\n\t\ttype filter hook prerouting priority mangle; policy accept;\n\t\t%s ct direction reply accept\n%s\t\t%s drop\n\t}\n' "$match" "$accepts" "$match"
fi

printf 'table inet pod_guard\ndelete table inet pod_guard\ntable inet pod_guard {\n\tchain prerouting {\n\t\ttype filter hook prerouting priority raw; policy accept;\n\t\tiif != lo ip saddr %s ip daddr %s drop\n\t}\n%s}\n' "$network" "${rule#* }" "$bridge_chain" | nft -f -
