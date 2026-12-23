# X45's terminals: each under a virtual display with software GL, so nothing here times a paint.
# `matrix.sh` builds and runs this; the probe and the host's zellij are mounted in.
FROM ubuntu:26.04
ARG WEZTERM=20240203-110809-5046fc22
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        alacritty foot ghostty kitty konsole xterm weston xwayland \
        xvfb imagemagick x11-utils x11-apps mesa-utils libgl1-mesa-dri libegl-mesa0 dbus-x11 \
        fonts-dejavu-core tmux openssh-server openssh-client python3 ca-certificates curl locales \
    && curl -fsSL -o /tmp/wezterm.deb \
        "https://github.com/wezterm/wezterm/releases/download/${WEZTERM}/wezterm-${WEZTERM}.Ubuntu22.04.deb" \
    && apt-get install -y --no-install-recommends /tmp/wezterm.deb \
    && rm -rf /tmp/wezterm.deb /var/lib/apt/lists/*
# one user, who can ssh to this same container with no password
RUN (id -u ubuntu >/dev/null 2>&1 && userdel -r ubuntu || true) && useradd -m -u 1000 -s /bin/bash lab \
    && mkdir -p /run/sshd /home/lab/.ssh && ssh-keygen -q -t ed25519 -N '' -f /home/lab/.ssh/id_ed25519 \
    && cp /home/lab/.ssh/id_ed25519.pub /home/lab/.ssh/authorized_keys \
    && printf 'Host *\n  StrictHostKeyChecking no\n  UserKnownHostsFile /dev/null\n  LogLevel ERROR\n' \
        > /home/lab/.ssh/config \
    && chown -R lab:lab /home/lab/.ssh && chmod 700 /home/lab/.ssh && chmod 600 /home/lab/.ssh/*
ENV LANG=C.UTF-8 LIBGL_ALWAYS_SOFTWARE=1 XDG_RUNTIME_DIR=/tmp/run
