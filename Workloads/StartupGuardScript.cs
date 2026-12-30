namespace ValkeyCube.Workloads;

public static class StartupGuardScript
{
    public const string Script = """
        #!/bin/sh
        set -eu
        umask 077
        mode=$1
        expected=$2
        data=${DATA_DIR:-/data}
        config=${CONFIG_DIR:-/etc/valkey}
        native=${EXPECTED_NATIVE_ID:-}
        marker="$data/.valkey-cube-incarnation"

        volume_error() { echo "Unsafe volume: $*" >&2; exit 78; }
        native_error() { echo "Invalid $mode native identity: $*" >&2; exit 79; }

        case "$mode" in
          cluster-data|sentinel-data|sentinel-voter) ;;
          *) volume_error "unknown mode" ;;
        esac
        [ -d "$data" ] && [ -r "$data" ] && [ -x "$data" ] || volume_error "inaccessible data directory"
        [ -n "$expected" ] || volume_error "empty expected identity"
        for path in "$marker" "$data/nodes.conf" "$data/valkey.conf" "$data/sentinel.conf" "$data/.valkey-restore-complete"; do
          [ ! -L "$path" ] || volume_error "unexpected symlink $path"
          if [ -e "$path" ] && [ ! -f "$path" ]; then volume_error "not a regular file: $path"; fi
        done

        if [ -f "$marker" ]; then
          awk -v id="$expected" 'NR != 1 || $0 != id { bad=1 } END { exit (bad || NR != 1) }' "$marker" ||
            volume_error "incarnation mismatch, expected $expected"
        else
          for path in "$data"/* "$data"/.[!.]* "$data"/..?*; do
            if [ ! -e "$path" ] && [ ! -L "$path" ]; then continue; fi
            [ ! -L "$path" ] || volume_error "unmarked symlink $path"
            case "$path" in
              "$data/lost+found"|"$data/.valkey-restore-complete") ;;
              "$data/dump.rdb"|"$data/appendonlydir")
                [ -f "$data/.valkey-restore-complete" ] || volume_error "unmarked Valkey data $path" ;;
              *) volume_error "unexpected state without incarnation: $path" ;;
            esac
          done
          [ -z "$native" ] || native_error "pinned identity on unmarked volume"
          ( set -C; printf '%s\n' "$expected" > "$marker" ) || volume_error "cannot claim volume"
        fi

        check_native() {
          awk -v mode="$mode" -v expected="$native" '
            mode == "cluster-data" && $3 ~ /(^|,)myself(,|$)/ {
              count++; id=$1
              if ($3 ~ /(^|,)myself,([^,]+,)*myself(,|$)/) bad=1
            }
            mode == "sentinel-voter" && tolower($1) == "sentinel" && tolower($2) == "myid" {
              count++; id=$3; if (NF != 3) bad=1
            }
            END {
              exit (bad || count != 1 || length(id) != 40 || id ~ /[^0-9a-f]/ ||
                    (expected != "" && ("id:" id) != ("id:" expected)))
            }' "$1" || native_error "missing, duplicate, malformed or mismatched ID in $1"
        }

        case "$mode" in
          cluster-data)
            if [ -s "$data/nodes.conf" ]; then check_native "$data/nodes.conf"
            elif [ -e "$data/nodes.conf" ] || [ -n "$native" ]; then
              native_error "empty or missing nodes.conf"
            fi
            exec valkey-server "$config/managed.conf" ;;
          sentinel-data)
            [ -e "$data/valkey.conf" ] || : > "$data/valkey.conf"
            # CLI includes are evaluated after all directives appended by CONFIG REWRITE.
            exec valkey-server "$data/valkey.conf" --include "$config/managed.conf" ;;
          sentinel-voter)
            file="$data/sentinel.conf"
            if [ -s "$file" ]; then
              check_native "$file"
            elif [ -e "$file" ] || [ -n "$native" ]; then
              native_error "empty or missing sentinel.conf"
            else
              [ -r "$config/sentinel-bootstrap.conf" ] && [ -s "$config/sentinel-bootstrap.conf" ] ||
                native_error "missing or empty sentinel-bootstrap.conf"
              temp=$(mktemp "$file.XXXXXX")
              cat "$config/sentinel-bootstrap.conf" > "$temp"
              chmod 600 "$temp"
              mv "$temp" "$file"
            fi
            exec valkey-sentinel "$file" --include "$config/sentinel-managed.conf" ;;
        esac
        """;
}
