#!/bin/bash
# The one privileged script of the Tailscale join. The launcher runs it as root over SSH (scripts/infra/tailscale_key.py) in a clean shell: sudo -n -u root, then env -i with only
# PATH and LC_ALL, then bash --noprofile --norc with the script text as the argument of -c, and the host name, the tag, the client version, a run folder and a mode as
# arguments. No startup file, BASH_ENV, inherited function, trap or shell option reaches it. As a second line, it resets the settings that a shell can inherit and stops
# with unsafe_shell, before it reads anything or removes anything, when a reset fails or when BASH_ENV, a function or a trap is still present. Then it reads its
# effective user ID (id -u from the clean PATH) and stops with not_root unless it is 0, before any answer: a sudo policy whose default user is not root never passes.
# Modes: probe answers ready and reads nothing; status prints the client's status as JSON, or a NoClient status when no client is installed; version prints the
# client's version or none; folder answers present or absent for the key folder; join checks the run folder and the client lookup, then prints the line
# ready_for_key, and only then reads the key, as the one line of standard input, and joins. The launcher writes the key in the same SSH session only after that
# line, so nothing that runs before this script (the login shell of the account and its startup files) can read it, and a join that sudo refuses gets nothing.
# Absence needs proof. The client counts as not installed only when every PATH entry is an absolute folder that can be searched and none holds anything named
# tailscale; an entry that holds something of that name that is not a file that can be run (a file without the execute bit, a dangling link, a folder) is not
# absence either. Otherwise the script stops with client_lookup, before the key is read, and installs nothing. The run folder is used (folder and join modes) only when it is a real folder, not a link, of the running user
# that no group or other user can write; otherwise the script stops with run_folder, so an empty listing of a linked or shared folder is never absence.
# The key is never in an argument, an exported variable, a trace, an output or an error text: it is read into a variable that is not exported.
# The key goes to a mode 0400 file in a fixed folder under the given run folder (/run, which is memory on the host), is read by `tailscale up`, and is removed. The file stays on disk
# while `tailscale up` runs because the client's acceptance of a key from a descriptor (file:/dev/stdin) is not verified for the pinned version; a file that is removed and checked
# is the design that does not depend on it. The node is not ephemeral: Tailscale removes an ephemeral node while the machine is off. The client keeps its login, so no unit and no
# key stay on the machine. The client is installed only when none is installed: a client of another version, or one whose version command fails, is refused, never replaced. The same
# absolute-path and pinned-version checks run on a client that the script has just installed.
# Removal needs proof of ownership. The script makes the folder itself (a mkdir that fails when anything is there), writes a marker file first with fixed content and mode 0400, and
# arms its cleanup only after that mkdir succeeded. It removes the key file first, then, once a listing that exited 0 shows nothing but the marker, the marker and the folder
# (rmdir, never a recursive delete), so a key file that cannot be removed keeps its marker and the next run can prove the folder its own. It says joined only after each
# command exited 0 and a listing of the run folder that itself exited 0 shows the folder gone; it disarms the cleanup after that. A stop signal (INT, TERM, HUP) that arrives
# from the start of `tailscale up` is recorded, the folder is still removed, and the answer is stopped, never joined. A folder that an earlier killed run left is removed
# first only when it is provably that run's: a real folder that the running user owns with mode 0700, holding exactly the marker (mode 0400, its exact bytes and size), or the marker and a key
# file (mode 0400). Anything else at that path, and any check that cannot run, ends the run with foreign_folder before the key is written, and nothing is removed.
# Join answers one word after its ready line. Exit 0: joined. Exit 3: a fixed refusal word (not_root, bad_arguments, unsafe_shell, run_folder and client_lookup come
# before the ready line; bad_form, cannot_write, cannot_remove, foreign_folder, client_version, install_failed, join_failed and stopped after it).
set +x
set +a
set -u
umask 077

refuse() {
  printf '%s\n' "$1"
  exit 3
}

unset GLOBIGNORE || refuse unsafe_shell
set +f || refuse unsafe_shell
shopt -s dotglob || refuse unsafe_shell
shopt -u nullglob failglob nocaseglob || refuse unsafe_shell
LC_ALL=C || refuse unsafe_shell
[ -z "${BASH_ENV+x}${ENV+x}" ] || refuse unsafe_shell
[ "$(declare -F)" = 'declare -f refuse' ] || refuse unsafe_shell
uid=$(id -u 2> /dev/null) || refuse not_root
[ "$uid" = 0 ] || refuse not_root

[ "$#" -eq 5 ] || refuse bad_arguments
name=$1
tag=$2
version=$3
run_root=$4
mode=$5
[[ $name =~ ^[a-z][a-z0-9-]{0,62}$ ]] || refuse bad_arguments
[[ $tag =~ ^tag:[a-z][a-z0-9-]{0,62}$ ]] || refuse bad_arguments
[[ $version =~ ^[0-9]+[.][0-9]+[.][0-9]+$ ]] || refuse bad_arguments
[[ $mode =~ ^(probe|status|version|folder|join)$ ]] || refuse bad_arguments
[[ $run_root =~ ^/ ]] || refuse bad_arguments
[ -d "$run_root" ] || refuse bad_arguments
[ "$mode" != probe ] || {
  printf '%s\n' ready
  exit 0
}

folder="$run_root/tailscale_join"
marker="$folder/joined_by"
keyfile="$folder/auth_key"
marker_text='tailscale_join key folder v1'
armed=0

folder_listing() {
  local found
  found=$(find "$run_root" -mindepth 1 -maxdepth 1 -name tailscale_join -print 2> /dev/null) || return 2
  [ -n "$found" ]
}
exact_mode() {
  local found
  found=$(find "$1" -maxdepth 0 -perm "$2" -print 2> /dev/null) || return 1
  [ "$found" = "$1" ]
}
own_file() {
  [ -f "$1" ] && [ ! -L "$1" ] && [ -O "$1" ] && exact_mode "$1" 0400
}
own_folder() {
  local entries content found
  [ -d "$folder" ] && [ ! -L "$folder" ] && [ -O "$folder" ] && exact_mode "$folder" 0700 || return 1
  entries=("$folder"/*)
  case ${#entries[@]} in
    1) [ "${entries[0]}" = "$marker" ] || return 1 ;;
    2) [ "${entries[0]}" = "$keyfile" ] && [ "${entries[1]}" = "$marker" ] && own_file "$keyfile" || return 1 ;;
    *) return 1 ;;
  esac
  own_file "$marker" || return 1
  found=$(find "$marker" -maxdepth 0 -size "$((${#marker_text} + 1))c" -print 2> /dev/null) || return 1
  [ "$found" = "$marker" ] || return 1
  content=''
  IFS= read -r -d '' -n "$((${#marker_text} + 1))" content < "$marker"
  [ "$content" = "$marker_text"$'\n' ]
}
only_marker_left() {
  local found
  found=$(find "$folder" -mindepth 1 -maxdepth 1 ! -name joined_by -print 2> /dev/null) || return 1
  [ -z "$found" ]
}
remove_own() {
  local present=0
  rm -f -- "$keyfile" > /dev/null 2>&1 || return 1
  only_marker_left || return 1
  rm -f -- "$marker" > /dev/null 2>&1 || return 1
  rmdir -- "$folder" > /dev/null 2>&1 || return 1
  folder_listing || present=$?
  [ "$present" -eq 1 ]
}
clear_stale() {
  local present=0
  folder_listing || present=$?
  [ "$present" -ne 2 ] || refuse cannot_remove
  [ "$present" -eq 0 ] || return 0
  own_folder || refuse foreign_folder
  remove_own || refuse cannot_remove
}
abort() {
  if remove_own; then
    armed=0
    trap - EXIT
    refuse "$1"
  fi
  refuse cannot_remove
}
cleanup_on_exit() {
  [ "$armed" -eq 1 ] || return 0
  remove_own > /dev/null 2>&1
}

find_client() {
  local rest="$PATH:" entry
  client=''
  while [ -n "$rest" ]; do
    entry=${rest%%:*}
    rest=${rest#*:}
    case $entry in /*) ;; *) refuse client_lookup ;; esac
    [ -d "$entry" ] && [ -x "$entry" ] || refuse client_lookup
    if [ -e "$entry/tailscale" ] || [ -L "$entry/tailscale" ]; then
      [ -f "$entry/tailscale" ] && [ -x "$entry/tailscale" ] || refuse client_lookup
      client=$entry/tailscale
      return 0
    fi
  done
}
# The first line of the client's version output, printed only when the command and od exited 0 and the line is digits and dots ended by a newline. The bytes
# are checked as od prints them, so no byte is lost before the check (a command substitution drops a NUL, so a check of the text could see the pinned version).
version_line() {
  local hex pair line='' i
  hex=$("$client" version 2> /dev/null | od -An -v -tx1 && [ "${PIPESTATUS[0]}" -eq 0 ]) || return 1
  hex=${hex//[[:space:]]/}
  for ((i = 0; i < ${#hex}; i += 2)); do
    pair=${hex:i:2}
    case $pair in
      3[0-9]) line+=${pair:1} ;;
      2e) line+=. ;;
      0a)
        [ -n "$line" ] || return 1
        printf '%s\n' "$line"
        return 0
        ;;
      *) return 1 ;;
    esac
  done
  return 1
}
trusted_run_root() {
  local found
  [ -O "$run_root" ] || return 1
  found=$(find "$run_root" -maxdepth 0 -type d ! -perm -0020 ! -perm -0002 -print 2> /dev/null) || return 1
  [ "$found" = "$run_root" ]
}

case $mode in folder | join) trusted_run_root || refuse run_folder ;; esac

case $mode in
  status)
    find_client
    [ -n "$client" ] || {
      printf '%s\n' '{"BackendState": "NoClient"}'
      exit 0
    }
    exec "$client" status --json
    ;;
  version)
    find_client
    [ -n "$client" ] || {
      printf '%s\n' none
      exit 0
    }
    installed=$(version_line) || refuse client_version
    printf '%s\n' "$installed"
    exit 0
    ;;
  folder)
    present=0
    folder_listing || present=$?
    case $present in
      0) printf '%s\n' present ;;
      1) printf '%s\n' absent ;;
      *) refuse cannot_list ;;
    esac
    exit 0
    ;;
esac

find_client
printf '%s\n' ready_for_key
unset key extra
key=''
extra=''
IFS= read -r -n 200 key || [ -n "$key" ] || refuse bad_form
IFS= read -r -n 1 extra && refuse bad_form
[[ $key =~ ^tskey-auth-[A-Za-z0-9-]{20,150}$ ]] || refuse bad_form

if [ -z "$client" ]; then
  {
    install -d -m 0755 /usr/share/keyrings &&
      curl -fsSL --retry 5 --max-time 60 https://pkgs.tailscale.com/stable/ubuntu/noble.noarmor.gpg -o /usr/share/keyrings/tailscale-archive-keyring.gpg &&
      curl -fsSL --retry 5 --max-time 60 https://pkgs.tailscale.com/stable/ubuntu/noble.tailscale-keyring.list -o /etc/apt/sources.list.d/tailscale.list &&
      apt-get update &&
      DEBIAN_FRONTEND=noninteractive apt-get install -y "tailscale=$version"
  } > /dev/null 2>&1 || refuse install_failed
  find_client
  [ -n "$client" ] || refuse install_failed
fi
installed=$(version_line) || refuse client_version
[ "$installed" = "$version" ] || refuse client_version

clear_stale
mkdir -m 0700 -- "$folder" > /dev/null 2>&1 || refuse cannot_write
armed=1
trap cleanup_on_exit EXIT
(umask 277 && printf '%s\n' "$marker_text" > "$marker") || abort cannot_write
(umask 277 && printf '%s' "$key" > "$keyfile") || abort cannot_write

stopped=0
trap 'stopped=1' INT TERM HUP
joined=0
"$client" up --auth-key="file:$keyfile" --advertise-tags="$tag" --hostname="$name" --ssh --timeout=120s > /dev/null 2>&1 && joined=1
unset key extra
remove_own || refuse cannot_remove
armed=0
trap - EXIT
[ "$stopped" -eq 0 ] || refuse stopped
[ "$joined" -eq 1 ] || refuse join_failed
printf 'joined\n'
