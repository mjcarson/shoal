#!/bin/bash
# Runs in the lab's container as root: every terminal by every way in, a screenshot a stage.
# TERMS and WAYS narrow it, and ARGS goes to the probe.
set -u
TERMS=${TERMS:-"kitty ghostty wezterm foot xterm konsole alacritty"}
WAYS=${WAYS:-"plain tmux-off tmux-on zellij ssh ssh-slow"}
ARGS=${ARGS:-}
IMAGE=${IMAGE:-/images/photo.png}
STAGES="1-open 2-same 3-moved 4-narrow 5-closed"

mkdir -p /tmp/run /tmp/.X11-unix /home/lab/.config/zellij && chown lab /tmp/run && chmod 700 /tmp/run && chmod 1777 /tmp/.X11-unix
/usr/sbin/sshd -p 2222
# 100 ms each way at 20 Mbit/s: an operator an ocean away
runuser -u lab -- python3 /lab/slow-link.py 2223 2222 100 20 &
cat > /home/lab/.config/zellij/config.kdl <<'KDL'
show_startup_tips false
show_release_notes false
KDL
chown -R lab /home/lab/.config
# as the same user as the terminals, or weston is refused its shared memory
runuser -u lab -- Xvfb :9 -screen 0 1400x1000x24 +extension GLX >/tmp/xvfb.log 2>&1 &
sleep 2
export DISPLAY=:9

# write the command a terminal runs for one way in
way() { # way dir
    local probe="/probe show $IMAGE --sync $2 --out $2/record.json $ARGS"
    case $1 in
        plain) echo "exec $probe" ;;
        # the crate turns passthrough on by running tmux, which an empty PATH stops
        tmux-off) echo "exec tmux -L off$$ new-session 'PATH=/none $probe 2>$2/stderr'" ;;
        tmux-on) echo "exec tmux -L on$$ new-session '$probe 2>$2/stderr; tmux show -p allow-passthrough > $2/passthrough'" ;;
        zellij)
            cat > "$2/layout.kdl" <<KDL
layout {
    pane command="bash" close_on_exit=true {
        args "-c" "$probe 2>$2/stderr"
    }
}
KDL
            echo "exec zellij --layout $2/layout.kdl" ;;
        # tmux on the far side, and zellij on the near one, whose variables ssh does not carry
        ssh-tmux) echo "exec ssh -t -p 2222 localhost \"tmux -L far new-session '$probe 2>$2/stderr'\"" ;;
        zellij-ssh)
            cat > "$2/layout.kdl" <<KDL
layout {
    pane command="ssh" close_on_exit=true {
        args "-t" "-p" "2222" "localhost" "$probe 2>$2/stderr"
    }
}
KDL
            echo "exec zellij --layout $2/layout.kdl" ;;
        ssh) echo "exec ssh -t -p 2222 localhost '$probe 2>$2/stderr'" ;;
        ssh-slow) echo "exec ssh -t -p 2223 localhost '$probe 2>$2/stderr'" ;;
    esac
}

# start a terminal of about 120 by 40 cells running a script
launch() { # terminal script
    case $1 in
        kitty) kitty -o remember_window_size=no -o initial_window_width=120c -o initial_window_height=40c \
            -o confirm_os_window_close=0 "$2" ;;
        ghostty) dbus-run-session ghostty --gtk-single-instance=false --window-width=120 --window-height=40 \
            --confirm-close-surface=false --window-decoration=none -e "$2" ;;
        wezterm) wezterm --config initial_cols=120 --config initial_rows=40 --config 'front_end="Software"' \
            --config check_for_updates=false start --always-new-process -- "$2" ;;
        # foot is Wayland's alone, so it gets a compositor drawing in the same display
        foot) weston --backend=x11 --renderer=pixman --shell=kiosk --width=1200 --height=900 --socket=wl-foot \
            --idle-time=0 & sleep 3; WAYLAND_DISPLAY=wl-foot foot "$2"; kill %1 ;;
        xterm) xterm -ti 340 -fa 'DejaVu Sans Mono' -fs 11 -geometry 120x40 -e "$2" ;;
        # it keeps its cell size to itself unless told otherwise, and sixel can't be scaled without it
        xterm-ops) xterm -ti 340 -xrm 'XTerm*allowWindowOps: true' -fa 'DejaVu Sans Mono' -fs 11 -geometry 120x40 -e "$2" ;;
        konsole) dbus-run-session konsole --geometry 1200x900 --hide-menubar --hide-tabbar -e "$2" ;;
        alacritty) alacritty -o window.dimensions.columns=120 -o window.dimensions.lines=40 -e "$2" ;;
    esac
}
export -f launch

for term in $TERMS; do
    for way in $WAYS; do
        dir=/out/$term/$way
        rm -rf "$dir" && mkdir -p "$dir" && chown -R lab "/out/$term"
        { echo '#!/bin/bash'; way "$way" "$dir"; } > "$dir/run.sh"
        chown lab "$dir"/* && chmod +x "$dir/run.sh"
        # a session of its own, so everything it started can be ended with it
        setsid runuser -u lab -- env HOME=/home/lab USER=lab bash -c "launch $term $dir/run.sh" >"$dir/terminal.log" 2>&1 &
        pid=$!
        for stage in $STAGES; do
            for _ in $(seq 100); do [ -e "$dir/$stage.ready" ] && break; sleep 0.1; done
            # the terminal is given time to read and paint what was written, more of it down a slow link
            if [ "$way" = ssh-slow ]; then sleep 4; else sleep 1.5; fi
            import -window root "$dir/$stage.png"
            [ -e "$dir/$stage.ready" ] || { echo "$term $way: never reached $stage"; break; }
            touch "$dir/$stage.ack"
        done
        for _ in $(seq 40); do [ -s "$dir/record.json" ] && break; sleep 0.1; done
        sleep 0.5
        kill -- -$pid 2>/dev/null; pkill -u lab -x "zellij|tmux: server|weston|foot|ghostty|kitty|konsole|xterm|alacritty|wezterm-gui"
        sleep 1
        python3 - "$dir" "$term" "$way" <<'PY'
import json, os, sys
path, term, way = os.path.join(sys.argv[1], "record.json"), *sys.argv[2:]
if not os.path.exists(path):
    print(f"{term:10} {way:9} no record")
else:
    r = json.load(open(path))
    sent = " ".join(f"{s['name'][2:]}={s['bytes']}" for s in r["stages"])
    print(f"{term:10} {way:9} {r['detected']:10} font {r['font']} screen {r['screen']} "
          f"drew {r['drawn']} name {r['name']} in {r['name_ms']:.0f} ms detect {r['detect_ms']:.0f} ms strays {len(r['strays'])} {sent}")
PY
    done
done
