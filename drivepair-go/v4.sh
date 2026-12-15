# Optional interactive helpers for Bash and Zsh. Source this file; no cd hook.
dp4() { "$HOME/.drivepair/drivepair" v4 "$@"; }

dcd() {
    if [ "$#" -ne 1 ] || [ -z "$1" ]; then
        printf '%s\n' 'usage: dcd MyDrive/relative/project' >&2
        return 2
    fi
    local rel=${1#/}
    rel=${rel%/}
    case "/$rel/" in
        *'/../'*|*'/./'*|*'//'*) printf '%s\n' 'Expected a project path, not the Drive root or a traversal.' >&2; return 2 ;;
    esac
    if [ ! -d "$HOME/Drive/$rel" ]; then
        dp4 pin -- "$rel" || return
    fi
    builtin cd -- "$HOME/Drive/$rel"
}
